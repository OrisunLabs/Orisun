package rules

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
)

const eventTypeKey = orisun.EventTypeKey

// DryRunResult reports how a proposed rule judges existing events.
type DryRunResult struct {
	// Evaluated counts events of the type that triggers the rule.
	Evaluated int
	// Rejected counts evaluated events that break the rule.
	Rejected int
	// Violations holds the earliest rejected events, up to the requested limit.
	Violations []Violation
	// UnseenFields lists fields that the rule reads but that no judged event, or
	// none of the events found for it, has. A name may be misspelled: a missing
	// field equals nothing, so a $not around it always holds.
	UnseenFields []string
	// MissingIndexes lists the fields of each index that the rule needs and the
	// boundary lacks. Without them, enabling the rule makes saves scan history
	// while they hold the write lock. The storage backend fills it in.
	MissingIndexes [][]orisun.BoundaryIndexField
}

// Violation is one event that breaks a proposed rule.
type Violation struct {
	Position orisun.Position
	Reason   string
}

// DryRun judges a boundary's history by a proposed rule in one ordered pass.
// Each event is judged against the log as it stood when that event was saved,
// including earlier events that would themselves have been rejected.
//
// Rules compare by equality only, so the latest match of every criterion is
// found by the values it binds. The pass needs no index, and its memory grows
// with the number of distinct values.
type DryRun struct {
	rule    *Rule
	keys    []string
	latest  map[string]*replayLookup
	reads   []fieldRead
	allData bool
	limit   int
	result  DryRunResult
}

// replayLookup is a lookup with the history that can answer it.
type replayLookup struct {
	fields   []string // that expressions read from the found event
	patterns []replayPattern
}

// replayPattern records the latest event for each combination of values that
// the pattern's references can take.
type replayPattern struct {
	terms  pattern
	keys   []int // index of each term's key in DryRun.keys
	latest map[string]*record
}

// fieldRead tracks whether a field that an expression reads was ever present.
type fieldRead struct {
	lookup, field string // lookup is empty for the judged event
	possible      bool   // some event could have had the field
	seen          bool
}

// DryRunEvent is one stored event. Events must arrive in position order.
type DryRunEvent struct {
	Position  orisun.Position
	EventType string
	// Data is required for events of type Rule.On, and for all events if
	// NeedsAllData.
	Data string
	// EmittedBy is the rule that the event's metadata names as its source, or
	// empty. Unlike a save, a dry run has to believe it.
	EmittedBy string
	// Values aligns with DryRun.Keys.
	Values []DryRunValue
}

// DryRunValue is a field as the storage backend renders it for equality. Found
// is false for a missing or null field, which equals nothing.
type DryRunValue struct {
	Text  string
	Found bool
}

// NewDryRun prepares a pass over the $RuleDefined payload definition that keeps
// at most limit violations.
func NewDryRun(definition string, limit int) (*DryRun, error) {
	if limit < 0 {
		return nil, statuscode.New(statuscode.InvalidArgument, "limit cannot be negative")
	}
	rule, err := Parse(definition)
	if err != nil {
		return nil, statuscode.New(statuscode.InvalidArgument, err.Error())
	}
	run := &DryRun{rule: rule, limit: limit}
	run.latest = make(map[string]*replayLookup, len(rule.latest))
	for _, l := range rule.latest {
		run.latest[l.name] = &replayLookup{patterns: run.prepare(l.patterns)}
	}
	note := func(e expression) error {
		read := fieldRead{lookup: e.lookup, field: e.field}
		if e.field == "" || slices.Contains(run.reads, read) ||
			(e.operator == eventReference && slices.ContainsFunc(rule.compute, func(c computation) bool { return c.field == e.field })) {
			return nil
		}
		run.reads = append(run.reads, read)
		if e.operator == latestReference {
			l := run.latest[e.lookup]
			l.fields = append(l.fields, e.field)
			run.allData = run.allData || e.field != eventTypeKey
		}
		return nil
	}
	for _, c := range rule.compute {
		_ = c.value.visit(note)
	}
	for _, condition := range rule.require {
		_ = condition.visit(note)
	}
	for _, e := range rule.emit {
		for _, field := range e.fields {
			_ = field.value.visit(note)
		}
	}
	return run, nil
}

// Rule returns the proposed rule.
func (d *DryRun) Rule() *Rule { return d.rule }

func (d *DryRun) prepare(patterns []pattern) []replayPattern {
	prepared := make([]replayPattern, len(patterns))
	for i, terms := range patterns {
		prepared[i] = replayPattern{terms: terms, keys: make([]int, len(terms)), latest: make(map[string]*record)}
		for j, t := range terms {
			index := slices.Index(d.keys, t.key)
			if index < 0 {
				index = len(d.keys)
				d.keys = append(d.keys, t.key)
			}
			prepared[i].keys[j] = index
		}
	}
	return prepared
}

// Keys lists the fields that Observe needs from every event.
func (d *DryRun) Keys() []string { return d.keys }

// NeedsAllData reports whether the rule reads fields of the events it finds, and
// so whether Observe needs the data of every event.
func (d *DryRun) NeedsAllData() bool { return d.allData }

// Criteria selects every event that can affect the result. Nil selects all
// events, including system events.
func (d *DryRun) Criteria() []orisun.ReadCriterion {
	criteria := []orisun.ReadCriterion{{Tags: []orisun.ReadTag{{Key: eventTypeKey, Value: d.rule.on}}}}
	for _, l := range d.rule.latest {
		for _, terms := range l.patterns {
			var criterion orisun.ReadCriterion
			for _, t := range terms {
				if !t.fromEvent {
					criterion.Tags = append(criterion.Tags, orisun.ReadTag{Key: t.key, Value: t.value})
				}
			}
			if len(criterion.Tags) == 0 {
				return nil
			}
			criteria = append(criteria, criterion)
		}
	}
	return criteria
}

// Observe judges one event, then adds it to the history of later ones.
func (d *DryRun) Observe(event DryRunEvent) error {
	if event.EventType == d.rule.on {
		d.result.Evaluated++
		if err := d.judge(event); err != nil {
			if statuscode.CodeOf(err) != statuscode.FailedPrecondition {
				return err
			}
			d.result.Rejected++
			if len(d.result.Violations) < d.limit {
				d.result.Violations = append(d.result.Violations, Violation{Position: event.Position, Reason: err.Error()})
			}
		}
	}
	system := orisun.IsSystemEventType(event.EventType)
	for _, l := range d.latest {
		var found *record
		for _, p := range l.patterns {
			if system && !p.requiresEventType() {
				continue
			}
			key, ok := p.storedKey(event.Values)
			if !ok {
				continue
			}
			if found == nil {
				var err error
				if found, err = l.record(event, d.allData); err != nil {
					return err
				}
			}
			p.latest[key] = found
		}
	}
	return nil
}

// record keeps only what expressions can read, because a dry run holds one
// record for every distinct value in history.
func (l *replayLookup) record(event DryRunEvent, readsData bool) (*record, error) {
	if !readsData {
		return newRecord(event.Position, event.EventType, "")
	}
	full, err := newRecord(event.Position, event.EventType, event.Data)
	if err != nil {
		return nil, err
	}
	kept := &record{position: full.position, members: make(map[string]string, len(l.fields))}
	for _, field := range l.fields {
		if value, ok := full.members[field]; ok {
			kept.members[field] = strings.Clone(value)
		}
	}
	return kept, nil
}

// Result returns the outcome for the events observed so far.
func (d *DryRun) Result() DryRunResult {
	result := d.result
	for _, read := range d.reads {
		if read.possible && !read.seen {
			name := read.field
			if read.lookup != "" {
				name = read.lookup + "." + name
			}
			result.UnseenFields = append(result.UnseenFields, name)
		}
	}
	return result
}

func (d *DryRun) judge(event DryRunEvent) error {
	judged, err := newRecord(event.Position, event.EventType, event.Data)
	if err != nil {
		return err
	}
	d.track("", judged)
	_, err = judge([]*Rule{d.rule}, event.EventType, event.Data, event.EmittedBy, func(l *lookup, fields map[string]string) (*record, error) {
		var latest *record
		for _, p := range d.latest[l.name].patterns {
			if found := p.latest[p.boundKey(fields)]; found != nil && (latest == nil || found.position.PreparePosition > latest.position.PreparePosition) {
				latest = found
			}
		}
		if latest != nil {
			d.track(l.name, latest)
		}
		return latest, nil
	})
	return err
}

func (d *DryRun) track(lookup string, found *record) {
	for i := range d.reads {
		if read := &d.reads[i]; read.lookup == lookup {
			_, present := found.members[read.field]
			read.possible, read.seen = true, read.seen || present
		}
	}
}

// requiresEventType reports whether the bound criterion names an event type,
// without which it cannot match system events.
func (p replayPattern) requiresEventType() bool {
	return slices.ContainsFunc(p.terms, func(t term) bool { return t.key == eventTypeKey })
}

// storedKey identifies the reference values under which an event matches. It
// reports false when the event cannot match the pattern at all.
func (p replayPattern) storedKey(values []DryRunValue) (string, bool) {
	var key strings.Builder
	for i, t := range p.terms {
		value := values[p.keys[i]]
		if !value.Found || (!t.fromEvent && value.Text != t.value) {
			return "", false
		}
		if t.fromEvent {
			appendKey(&key, value.Text)
		}
	}
	return key.String(), true
}

// boundKey identifies the values that the event being judged refers to.
func (p replayPattern) boundKey(fields map[string]string) string {
	var key strings.Builder
	for _, t := range p.terms {
		if t.fromEvent {
			appendKey(&key, fields[t.value])
		}
	}
	return key.String()
}

// appendKey length-prefixes each value so that different lists never collide.
func appendKey(key *strings.Builder, value string) {
	key.WriteString(strconv.Itoa(len(value)))
	key.WriteByte(':')
	key.WriteString(value)
}

// DryRunner judges a boundary's history by a proposed $RuleDefined payload and
// returns at most limit violations. It neither saves nor enables the rule.
type DryRunner func(ctx context.Context, boundary, definition string, limit int) (DryRunResult, error)
