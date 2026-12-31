package rules

import (
	"slices"

	"github.com/OrisunLabs/Orisun/orisun"
)

// unmatchable stands in for a referenced value when planning a lookup. No
// readable value equals it, because scalarText refuses U+FFFD.
const unmatchable = "\uFFFD"

// IndexNeed describes one lookup that a rule runs under the write lock.
type IndexNeed struct {
	// Criterion has the lookup's shape, with a placeholder for each reference.
	Criterion orisun.ReadCriterion
	// Selective lists the fields an index must narrow by. The event type alone
	// is not enough: finding one username among all registrations is a scan.
	Selective []string
	// Fields defines an index that answers the lookup from a single entry.
	Fields []orisun.BoundaryIndexField
}

// IndexNeeds lists the lookups that need more than the event-type index.
func (r *Rule) IndexNeeds() []IndexNeed {
	var needs []IndexNeed
	for _, terms := range r.latest {
		if need, ok := terms.indexNeed(); ok {
			needs = append(needs, need)
		}
	}
	for _, terms := range r.outcomes {
		// An outcome that keeps its context's references searches only the events
		// that the context's own index already isolates.
		isolated := slices.ContainsFunc(r.latest, func(context pattern) bool {
			return context.hasReference() && !slices.ContainsFunc(context, func(t term) bool { return !slices.Contains(terms, t) })
		})
		if need, ok := terms.indexNeed(); ok && !isolated {
			needs = append(needs, need)
		}
	}
	return needs
}

// MissingIndexes returns the field lists of indexes that would keep the rule's
// commit-time lookups from scanning. narrowedBy lists the fields by which the
// boundary's existing indexes can narrow one lookup.
func (r *Rule) MissingIndexes(narrowedBy func(orisun.ReadCriterion) ([]string, error)) ([][]orisun.BoundaryIndexField, error) {
	var missing [][]orisun.BoundaryIndexField
	for _, need := range r.IndexNeeds() {
		narrowed, err := narrowedBy(need.Criterion)
		if err != nil {
			return nil, err
		}
		unserved := slices.ContainsFunc(need.Selective, func(key string) bool { return !slices.Contains(narrowed, key) })
		known := slices.ContainsFunc(missing, func(fields []orisun.BoundaryIndexField) bool { return slices.Equal(fields, need.Fields) })
		if unserved && !known {
			missing = append(missing, need.Fields)
		}
	}
	return missing, nil
}

func (p pattern) hasReference() bool {
	return slices.ContainsFunc(p, func(t term) bool { return t.fromEvent })
}

func (p pattern) indexNeed() (IndexNeed, bool) {
	var need IndexNeed
	var references, literals []string
	for _, t := range p {
		value := t.value
		if t.fromEvent {
			value = unmatchable
			references = append(references, t.key)
		} else {
			literals = append(literals, t.key)
		}
		if !slices.ContainsFunc(need.Criterion.Tags, func(tag orisun.ReadTag) bool { return tag.Key == t.key }) {
			need.Criterion.Tags = append(need.Criterion.Tags, orisun.ReadTag{Key: t.key, Value: value})
		}
	}
	need.Selective = references
	if len(references) == 0 {
		need.Selective = slices.DeleteFunc(slices.Clone(literals), func(key string) bool { return key == eventTypeKey })
	}
	slices.Sort(need.Selective)
	need.Selective = slices.Compact(need.Selective)
	if len(need.Selective) == 0 {
		return IndexNeed{}, false
	}
	// Selective fields lead, and the event type comes last, so that lookups for
	// different event types share one index.
	slices.Sort(literals)
	keys := slices.Clone(need.Selective)
	for _, key := range append(slices.DeleteFunc(slices.Clone(literals), func(key string) bool { return key == eventTypeKey }), literals...) {
		if !slices.Contains(keys, key) {
			keys = append(keys, key)
		}
	}
	for _, key := range keys {
		need.Fields = append(need.Fields, orisun.BoundaryIndexField{JsonKey: key, ValueType: "text"})
	}
	return need, true
}
