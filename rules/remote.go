package rules

import (
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// This file serves backends whose database is a network round trip away. They
// ask for many lookups at once, and keep accepted saves in memory until a whole
// group is stored.

// Applies reports whether saving an event of this type needs Answer.
func (s *Set) Applies(eventType string) bool {
	return IsDefinition(eventType) || len(s.For(eventType)) > 0 || s.CheckSender(eventType) != nil || s != nil && s.types[eventType] != nil
}

// Prefetch calls find for the lookups that Original and Answer can need for a
// save. A caller can collect them, answer nil, and call Prefetch again once it
// has the results: lookups that depend on those then follow. It is only a
// forecast. Lookups that depend on events of the same group can be missing.
func (s *Set) Prefetch(requests []Request, dateCreated string, find Find) error {
	work := s.newWork(dateCreated)
	for _, request := range requests {
		active := s.For(request.EventType)
		if len(active) == 0 {
			continue
		}
		judged, err := newRecord(request.EventType, dateCreated, request.Data)
		if err != nil {
			return err
		}
		for _, rule := range active {
			if rule.id != "" {
				if id, err := rule.identity(judged); err == nil {
					if _, err := find([]orisun.ReadCriterion{id.query()}); err != nil {
						return err
					}
				}
			}
			// Answer reports whatever is wrong with the request.
			groups, err := rule.groups(judged)
			if err != nil {
				continue
			}
			for _, item := range groups {
				s := rule.scope(judged, item, work)
				for i := range rule.find {
					l := &rule.find[i]
					s.found[l.name] = nil
					criteria, err := l.bind(s)
					if err != nil || len(criteria) == 0 {
						continue
					}
					if s.found[l.name], err = find.record(criteria); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// Pending holds events that are accepted but not stored. The zero value is
// empty.
type Pending struct {
	events []FoundEvent
	index  eventIndex // of events, filled when a lookup first needs it
}

// Add appends an event. Data must be a valid JSON object.
func (p *Pending) Add(event FoundEvent) { p.events = append(p.events, event) }

// Latest returns the latest pending event matching any of the criteria, or nil.
// If certain is false, only the database can tell, or the event would read
// differently once stored: the caller must store the pending events and ask it.
func (p *Pending) Latest(criteria []orisun.ReadCriterion) (found *FoundEvent, certain bool, err error) {
	if len(p.events) == 0 {
		return nil, true, nil
	}
	plain := make([]criterion, len(criteria))
	for i, c := range criteria {
		if plain[i], certain = plainCriterion(c); !certain {
			return nil, false, nil
		}
	}
	for i := len(p.index.events); i < len(p.events); i++ {
		parsed, err := newRecord(p.events[i].EventType, p.events[i].DateCreated, p.events[i].Data)
		if err != nil {
			return nil, false, err
		}
		p.index.add(parsed)
	}
	latest, uncertain := p.index.latest(plain)
	switch {
	case uncertain != nil:
		return nil, false, nil
	case latest < 0:
		return nil, true, nil
	}
	return &p.events[latest], p.index.events[latest].readsAsStored(), nil
}

// plainCriterion accepts criteria that compare application fields and the event
// type in the ways that rules do.
func plainCriterion(c orisun.ReadCriterion) (criterion, bool) {
	plain := criterion{terms: make(pattern, len(c.Tags)), values: make([]string, len(c.Tags))}
	for i, tag := range c.Tags {
		operator := tag.Operator
		if operator == "eq" {
			operator = ""
		}
		if (operator != "" && operator != "lte" && operator != "gte") || (tag.Key != eventTypeKey && eventdata.IsReservedKey(tag.Key)) {
			return criterion{}, false
		}
		for _, earlier := range c.Tags[:i] {
			if operator == "" && earlier.Key == tag.Key {
				return criterion{}, false
			}
		}
		plain.terms[i], plain.values[i] = term{key: tag.Key, operator: operator}, tag.Value
	}
	return plain, len(c.Tags) > 0
}

// readsAsStored reports whether a database that normalizes JSON returns the
// same fields. It may keep one of a repeated field, and respell numbers.
func (r *record) readsAsStored() bool {
	for _, value := range r.members {
		if value == "" || !isNormalized(value) {
			return false
		}
	}
	return true
}

// isNormalized may be false for JSON that is.
func isNormalized(raw string) bool {
	normalized := true
	switch raw[0] {
	case '{':
		seen := make(map[string]bool)
		err := eventdata.VisitRootMembers(raw, func(key, value string) bool {
			normalized = !seen[key] && isNormalized(value)
			seen[key] = true
			return normalized
		})
		return normalized && err == nil
	case '[':
		items, err := parseRawArray(raw)
		return err == nil && !slices.ContainsFunc(items, func(item json.RawMessage) bool { return !isNormalized(string(item)) })
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return !strings.ContainsAny(raw, "eE") && !strings.HasPrefix(raw, "-0")
	}
	return true
}
