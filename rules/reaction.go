package rules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/OrisunLabs/Orisun/boundary"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// Reaction is the data of a $ReactionDefined event: a request that Orisun saves
// by itself for each row of a view.
//
//	for        the view whose rows are work to do
//	due        the field that says when, as a date or a moment; without it, at once
//	time_zone  where a date begins; without it, UTC
//	save       the request, worked out from the row
//	to         the boundary that gets the request; without it, its own
//	then       what to save in its own boundary once another one has the request
//
// A reaction keeps no state. Its request goes through the rules like any other,
// and the facts that follow must change the row. A rule with an id has to answer
// the request, because the same one may be sent more than once.
//
// No lock covers two boundaries, and so no fact of the other one can change the
// row. That is what then is for. It is a request with the same conditions.
type Reaction struct {
	name, view, due string
	zone            *time.Location
	request         recording
	to              string
	then            recording
	scope           *Rule // in which only the row has a name
	position        orisun.Position
}

func (r *Reaction) Name() string { return r.name }

// View names the view that the reaction follows.
func (r *Reaction) View() string { return r.view }

// Due is the field that says when a row is due, or empty.
func (r *Reaction) Due() string { return r.due }

// To names the other boundary that gets the request, or is empty.
func (r *Reaction) To() string { return r.to }

// Position is where the log defines the reaction.
func (r *Reaction) Position() orisun.Position { return r.position }

// ParseReaction reads the data of a $ReactionDefined event.
func ParseReaction(data string) (*Reaction, error) {
	reaction, err := parseReaction(data)
	if err != nil {
		return nil, fmt.Errorf("invalid reaction: %w", err)
	}
	return reaction, nil
}

func parseReaction(data string) (*Reaction, error) {
	if !json.Valid([]byte(data)) {
		return nil, errors.New("reaction is not valid JSON")
	}
	r := &Reaction{zone: time.UTC, scope: &Rule{rows: []assignment{}}}
	zoned := false
	err := visitObject(data, func(key, value string) (err error) {
		switch key {
		case "reaction":
			r.name, err = parseName(value)
		case "for":
			r.view, err = parseName(value)
		case "due":
			if r.due, err = parseName(value); err == nil {
				err = CheckRowField(r.due)
			}
		case "time_zone":
			var name string
			if name, err = parseName(value); err == nil {
				r.zone, err = timeZone(name)
			}
			zoned = true
		case "save":
			r.request, err = parseRecording(value)
		case "to":
			if r.to, err = parseName(value); err == nil {
				err = boundary.ValidateName(r.to)
			}
		case "then":
			r.then, err = parseRecording(value)
		default:
			return fmt.Errorf("unknown field %q", key)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		return nil
	})
	switch {
	case err != nil:
		return nil, err
	case r.name == "" || r.view == "" || r.request.eventType == "":
		return nil, errors.New("reaction, for, and save are required")
	case zoned && r.due == "":
		return nil, errors.New("time_zone has no meaning without due")
	case (r.to == "") != (r.then.eventType == ""):
		return nil, errors.New("to and then need each other: no event of another boundary can change the row")
	}
	for _, part := range r.parts() {
		if err := part.onlyReadsRow(); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// part is one of the requests of a reaction.
type part struct {
	name string // in the definition
	*recording
}

func (r *Reaction) parts() []part {
	parts := []part{{"save", &r.request}}
	if r.to != "" {
		parts = append(parts, part{"then", &r.then})
	}
	return parts
}

func (p part) onlyReadsRow() error {
	for i := range p.fields {
		a := &p.fields[i]
		err := a.value.visit(func(e *expression) error {
			switch {
			case e.operator == opNewID:
				return fmt.Errorf("%s would make every attempt a new request; let a fact carry the id to the row", opNewID)
			case e.source != "" && !e.local && e.source != rowName:
				return fmt.Errorf("unknown name %q; only %q has a meaning here", e.source, rowName)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("%s: field %q: %w", p.name, a.field, err)
		}
	}
	return nil
}

// checkReactions makes sure that every reaction has a view to follow and a rule
// that recognizes a repeated request.
func (s *Set) checkReactions() error {
	for _, r := range s.Reactions() {
		if err := s.checkReaction(r); err != nil {
			return statuscode.Errorf(statuscode.FailedPrecondition, "reaction %q cannot work: %v", r.name, err)
		}
	}
	return nil
}

func (s *Set) checkReaction(r *Reaction) error {
	view := s.views[r.view]
	if view == nil {
		return fmt.Errorf("view %q is not defined", r.view)
	}
	if r.due != "" {
		if !view.hasField(r.due) {
			return fmt.Errorf("due: %q is not a field of view %q", r.due, r.view)
		}
		if !view.hasIndexFor([]string{r.due}) {
			return fmt.Errorf("due: view %q needs an index that starts with %q", r.view, r.due)
		}
	}
	for _, p := range r.parts() {
		for i := range p.fields {
			if err := s.checkCallsOf("it", &p.fields[i].value); err != nil {
				return err
			}
			err := p.fields[i].value.visit(func(e *expression) error {
				if e.readsRow() && len(e.path) > 0 && !view.hasField(joined(e.path)) {
					return fmt.Errorf("%s: %q does not exist: view %q has no such field", p.name, e.name(), r.view)
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
	}
	if r.to != "" {
		return s.checkRequest(r, part{"then", &r.then})
	}
	return s.checkRequest(r, part{"save", &r.request})
}

// Accepts reports why the definitions of the boundary that gets the requests of
// a reaction cannot answer them, or nil. That boundary can change them at any
// time, so this is not known for good when the reaction is saved.
func (s *Set) Accepts(r *Reaction) error {
	return s.checkRequest(r, part{"save", &r.request})
}

// readsRow applies to the expressions of a reaction, where only the row has a
// name.
func (e *expression) readsRow() bool { return e.source != "" && !e.local }

// checkRequest makes sure that a rule recognizes a request that is repeated.
func (s *Set) checkRequest(r *Reaction, p part) error {
	if by, recorded := s.recorded[p.eventType]; recorded {
		return fmt.Errorf("%s: %s is recorded by rule %q, so it cannot be a request", p.name, p.eventType, by)
	}
	fromRow := make(map[string]bool)
	for i := range p.fields {
		_ = p.fields[i].value.visit(func(e *expression) error {
			fromRow[p.fields[i].field] = fromRow[p.fields[i].field] || e.readsRow()
			return nil
		})
	}
	recognized := false
	for _, rule := range s.byEventType[p.eventType] {
		if rule.id != "" && !fromRow[rule.id] {
			return fmt.Errorf("%s: %q is the id of %s, and has to come from the row", p.name, rule.id, p.eventType)
		}
		recognized = recognized || rule.id != ""
	}
	if !recognized {
		return fmt.Errorf("%s: a rule on %s with an id is required, because a request can be repeated", p.name, p.eventType)
	}
	c := &shapes{types: s.types, rule: r.scope, found: make(map[string]shape), steps: make(map[string]shape)}
	if err := c.checkFact(p.recording); err != nil {
		return fmt.Errorf("%s: %s: %v", p.name, p.eventType, err)
	}
	return nil
}

// Reactions lists the reactions in order of their names.
func (s *Set) Reactions() []*Reaction {
	if s == nil {
		return nil
	}
	reactions := make([]*Reaction, 0, len(s.reactions))
	for _, name := range slices.Sorted(maps.Keys(s.reactions)) {
		reactions = append(reactions, s.reactions[name])
	}
	return reactions
}

// Propose returns the set as it would be after one more definition.
func (s *Set) Propose(eventType, data string) (*Set, error) {
	change, err := ParseNewChange(eventType, data)
	if err != nil {
		return nil, statuscode.New(statuscode.InvalidArgument, err.Error())
	}
	next := s.With(change)
	if err := next.check(); err != nil {
		return nil, err
	}
	if change.view != nil {
		err = next.checkView(change.view)
	}
	return next, err
}

// Reaction returns a reaction by its name, or nil.
func (s *Set) Reaction(name string) *Reaction { return s.reactions[name] }

// Limits returns the last date and the last moment that are due.
func (r *Reaction) Limits(now time.Time) (date, moment string, err error) {
	today, err := dateIn(now, r.zone)
	return today.text(), now.UTC().Format(time.RFC3339Nano), err
}

// DueAt says when a row is due. It reports false for a row that never is,
// because its field is missing or is neither a date nor a moment.
func (r *Reaction) DueAt(row string) (time.Time, bool) {
	if r.due == "" {
		return time.Time{}, true
	}
	found, err := (&record{raw: row}).field(r.due)
	if err != nil || found == nil {
		return time.Time{}, false
	}
	text, err := textOf(found)
	if err != nil {
		return time.Time{}, false
	}
	if date, err := parseDate(text); err == nil {
		return time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, r.zone), true
	}
	at, err := parseMoment(text)
	return at, err == nil
}

// Request works out what to save for a row.
func (r *Reaction) Request(s *Set, row string) (Request, error) {
	return r.work(s, &r.request, row)
}

// Then works out what to save for a row once another boundary has the request.
func (r *Reaction) Then(s *Set, row string) (Request, error) {
	return r.work(s, &r.then, row)
}

func (r *Reaction) work(s *Set, request *recording, row string) (Request, error) {
	scope := &scope{work: s.newWork(""), rule: r.scope, found: map[string]*record{rowName: {raw: row}}}
	data, requirement, err := request.data(scope)
	if err != nil && requirement != "" {
		err = fmt.Errorf("%q does not hold: %w", requirement, err)
	}
	return Request{EventType: request.eventType, Data: data}, err
}

// hasField reports whether a row can have a field, or an object around it.
func (v *View) hasField(path string) bool {
	known := func(field string) bool { return path == field || strings.HasPrefix(path, field+".") }
	if slices.ContainsFunc(v.key, known) || slices.ContainsFunc(v.derive, func(a assignment) bool { return known(a.field) }) {
		return true
	}
	for _, handlers := range v.handlers {
		for _, h := range handlers {
			for _, set := range h.record {
				if slices.ContainsFunc(set.fields, func(a assignment) bool { return known(a.field) }) {
					return true
				}
			}
		}
	}
	return false
}
