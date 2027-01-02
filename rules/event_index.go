package rules

import "strings"

// eventIndex answers lookups among events that are not stored yet. A save can
// hold thousands of events while it blocks other writers, so comparing every
// event with every lookup would take too long.
type eventIndex struct {
	events []*record
	byKeys map[string]*patternIndex // by the keys that a pattern compares
}

// patternIndex groups events by the values that one pattern compares.
type patternIndex struct {
	added   int // how many events have been considered
	byValue map[string][]int
	// uncertain events have a value that only criterion.matches can judge.
	uncertain []int
}

func (x *eventIndex) add(event *record) { x.events = append(x.events, event) }

// candidates returns two ascending lists of events that include every match.
func (x *eventIndex) candidates(c criterion) (byValue, uncertain []int) {
	var keys strings.Builder
	for _, t := range c.terms {
		if t.operator == "" {
			appendKey(&keys, t.key)
		}
	}
	index := x.byKeys[keys.String()]
	if index == nil {
		index = &patternIndex{byValue: make(map[string][]int)}
		if x.byKeys == nil {
			x.byKeys = make(map[string]*patternIndex)
		}
		x.byKeys[keys.String()] = index
	}
	for ; index.added < len(x.events); index.added++ {
		switch key, comparable, certain := x.events[index.added].key(c.terms); {
		case !comparable:
		case certain:
			index.byValue[key] = append(index.byValue[key], index.added)
		default:
			index.uncertain = append(index.uncertain, index.added)
		}
	}
	var key strings.Builder
	for i, value := range c.values {
		if c.terms[i].operator == "" {
			appendKey(&key, value)
		}
	}
	return index.byValue[key.String()], index.uncertain
}

// key joins the values that a pattern compares for equality. The event is not comparable if
// one is missing, and the key is not certain if one is not plain text.
func (r *record) key(terms pattern) (key string, comparable, certain bool) {
	var joined strings.Builder
	certain = true
	for _, t := range terms {
		if t.operator != "" {
			continue
		}
		text := r.eventType
		if t.key != eventTypeKey {
			raw, ok := r.members[t.key]
			if !ok || raw == "null" {
				return "", false, false
			}
			var err error
			if raw == "" {
				certain = false
			} else if text, err = scalarText(raw); err != nil {
				certain = false
			}
		}
		appendKey(&joined, text)
	}
	return joined.String(), true, certain
}

// latest returns the last event that matches any of the criteria, or -1. It
// returns an error if a later event cannot be judged.
func (x *eventIndex) latest(criteria []criterion) (int, error) {
	latest := -1
	var failure error
	for _, c := range criteria {
		byValue, uncertain := x.candidates(c)
		for _, candidates := range [][]int{byValue, uncertain} {
			for i := len(candidates) - 1; i >= 0 && candidates[i] > latest; i-- {
				if matched, err := c.matches(x.events[candidates[i]]); matched || err != nil {
					latest, failure = candidates[i], err
					break
				}
			}
		}
	}
	if failure != nil {
		return -1, failure
	}
	return latest, nil
}
