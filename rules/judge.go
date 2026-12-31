package rules

import (
	"errors"
	"fmt"
	"strings"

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

// Judge applies the active rules to an event about to be saved, whose data must
// be a valid JSON object. It returns the data to store, with every computed
// field, or a FAILED_PRECONDITION error naming the rule that the event breaks.
// An event that cannot be shown to obey a rule breaks it.
func (s *Set) Judge(eventType, data string, find Find) (string, error) {
	return judge(s.For(eventType), eventType, data, func(l *lookup, fields map[string]string) (*record, error) {
		criteria := make([]orisun.ReadCriterion, len(l.patterns))
		for i, p := range l.patterns {
			criteria[i] = p.bind(fields)
		}
		found, err := find(criteria)
		if err != nil || found == nil {
			return nil, err
		}
		return newRecord(found.Position, found.EventType, found.Data)
	})
}

// findRecord looks up one lookup, given the text of the fields it refers to.
type findRecord func(l *lookup, fields map[string]string) (*record, error)

// judge lets every rule compute from the fields that were sent, and then checks
// every requirement against the completed event.
func judge(active []*Rule, eventType, data string, find findRecord) (string, error) {
	if len(active) == 0 {
		return data, nil
	}
	sent, err := newRecord(orisun.Position{}, eventType, data)
	if err != nil {
		return "", err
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
				return "", rule.violation(err.Error())
			}
			if scopes[i].latest[l.name], err = find(l, fields); err != nil {
				return "", err
			}
		}
		for _, c := range rule.compute {
			value, err := c.value.value(scopes[i])
			if err == nil && value == "" {
				err = c.value.missing(scopes[i])
			}
			if err != nil {
				return "", rule.violation(fmt.Sprintf("cannot compute %q: %v", c.field, err))
			}
			existing, exists := completed.members[c.field]
			if exists && !sameValue(existing, value) {
				return "", rule.violation(fmt.Sprintf("field %q must be %s", c.field, value))
			}
			if !exists {
				completed.members[c.field] = value
				name, err := json.Marshal(c.field)
				if err != nil {
					return "", err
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
				return "", rule.violation(fmt.Sprintf("requirement %d cannot be checked: %v", j+1, err))
			}
			if !held {
				return "", rule.violation(fmt.Sprintf("requirement %d does not hold%s", j+1, rule.evidence(scopes[i])))
			}
		}
	}
	return appendMembers(data, added.String()), nil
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
