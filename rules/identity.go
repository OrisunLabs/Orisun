package rules

import (
	"errors"
	"fmt"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/orisun"
)

// SavedEvent is an event of an earlier save.
type SavedEvent struct {
	EventType string
	Data      string
	Metadata  string
}

// Original finds the save that these requests repeat. A caller that lost the
// reply can then send the same save again: nothing is stored twice, and the
// caller learns where the original is. It returns nil for a new save, and a
// FAILED_PRECONDITION error if an id is already used by a different save.
//
// It must run before CCC checks. The original usually matches the caller's own
// context, so a repeated save would otherwise always look stale. saved returns
// the events of the save that holds the given position, in order.
func (s *Set) Original(requests []Request, find Find, saved func(orisun.Position) ([]SavedEvent, error)) (*orisun.Position, error) {
	for _, request := range requests {
		for i, rule := range s.For(request.EventType) {
			if rule.id == "" || sharesID(s.For(request.EventType)[:i], rule.id) {
				continue
			}
			judged, err := newRecord(request.EventType, "", request.Data)
			if err != nil {
				return nil, err
			}
			id, err := rule.identity(judged)
			if err != nil {
				return nil, err
			}
			found, err := find([]orisun.ReadCriterion{id.query()})
			if err != nil {
				return nil, err
			}
			if found == nil {
				continue
			}
			events, err := saved(found.Position)
			if err != nil {
				return nil, err
			}
			same, err := repeats(requests, events)
			if err != nil {
				return nil, err
			}
			if !same {
				return nil, rule.violation("", fmt.Sprintf("%s %q is already used by a different save at position (%d, %d)",
					rule.id, id.values[1], found.Position.CommitPosition, found.Position.PreparePosition))
			}
			return &found.Position, nil
		}
	}
	return nil, nil
}

// HasIdentity reports whether requests of this type can repeat an earlier one.
func (s *Set) HasIdentity(eventType string) bool {
	for _, rule := range s.For(eventType) {
		if rule.id != "" {
			return true
		}
	}
	return false
}

func sharesID(rules []*Rule, id string) bool {
	for _, rule := range rules {
		if rule.id == id {
			return true
		}
	}
	return false
}

// identity is the criterion that finds an earlier request with the same id.
func (r *Rule) identity(request *record) (criterion, error) {
	raw, err := request.value(r.id)
	var text string
	if err == nil && raw == "" {
		err = errors.New("is missing")
	} else if err == nil {
		text, err = scalarText(raw)
	}
	if err != nil {
		return criterion{}, r.violation("", fmt.Sprintf("its id, field %q: %v", r.id, err))
	}
	return criterion{terms: r.identityTerms, values: []string{r.on, text}}, nil
}

// checkIdentity refuses a save that holds one id twice.
func (p *pendingSave) checkIdentity(active []*Rule, request *record) error {
	for _, rule := range active {
		if rule.id == "" {
			continue
		}
		id, err := rule.identity(request)
		if err != nil {
			return err
		}
		earlier, err := p.latest([]criterion{id})
		if err != nil {
			return rule.violation("", err.Error())
		}
		if earlier != nil {
			return rule.violation("", fmt.Sprintf("%s %q appears twice in this save", rule.id, id.values[1]))
		}
	}
	return nil
}

// repeats reports whether callers sent the same events both times. Metadata is
// not compared, because trace ids change between attempts.
func repeats(requests []Request, saved []SavedEvent) (bool, error) {
	next := 0
	for _, event := range saved {
		recorded, err := isFact(event.Metadata)
		if err != nil {
			return false, err
		}
		if recorded {
			continue
		}
		if next == len(requests) || requests[next].EventType != event.EventType {
			return false, nil
		}
		same, err := eventdata.Same(requests[next].Data, event.Data)
		if !same || err != nil {
			return false, err
		}
		next++
	}
	return next == len(requests), nil
}

func isFact(metadata string) (bool, error) {
	if metadata == "" || metadata[0] != '{' {
		return false, nil
	}
	recorded := false
	err := eventdata.VisitRootMembers(metadata, func(key, _ string) bool {
		recorded = key == recordedByKey
		return !recorded
	})
	return recorded, err
}
