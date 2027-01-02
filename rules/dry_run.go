package rules

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
)

// DryRunResult reports how a proposed rule judges existing events.
type DryRunResult struct {
	// Evaluated counts events of the type that triggers the rule.
	Evaluated int
	// Rejected counts evaluated events that break the rule.
	Rejected int
	// Violations holds the earliest rejected events, up to the requested limit, or
	// up to 100 if it was 0.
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

// defaultPreviewLimit is how many examples a dry run or a preview returns unless
// the caller says otherwise.
const defaultPreviewLimit = 100

// PreviewLimit returns how many examples to return. Zero means that the caller
// did not say.
func PreviewLimit(limit int) (int, error) {
	if limit < 0 {
		return 0, statuscode.New(statuscode.InvalidArgument, "limit cannot be negative")
	}
	return cmp.Or(limit, defaultPreviewLimit), nil
}

// DryRun judges a boundary's history by a proposed rule in one ordered pass.
// Each event is judged against the log as it stood when that event was saved,
// including earlier events that would themselves have been rejected. The rule's
// own facts are not added to the log: only facts that it already holds count.
//
// The latest match of a criterion is found by the values that it binds, so the
// pass needs no index, and its memory grows with the number of distinct values.
// A criterion with a limit such as $at_most keeps every event it might find.
type DryRun struct {
	rule    *Rule
	active  *Set // whose functions the rule can call
	keys    []DryRunKey
	latest  map[string]*replayLookup
	reads   []fieldRead
	allData bool
	ids     map[string]orisun.Position // requests by their id
	limit   int
	result  DryRunResult
}

// replayLookup is a lookup with the history that can answer it.
type replayLookup struct {
	fields   []string // that expressions read from the found event
	whole    bool     // an expression uses the event as one value
	patterns []replayPattern
}

// replayPattern records the latest event for each combination of values that
// the pattern can ask for, or all of them if it has limits.
type replayPattern struct {
	terms   pattern
	keys    []int // index of each term's key in DryRun.keys
	limited bool
	latest  map[string][]candidate
}

// candidate is an event that a lookup may find.
type candidate struct {
	event *record
	// limited holds the fields that the pattern limits, in the order of its terms.
	limited []string
}

// fieldRead tracks whether a field that an expression reads was ever present.
type fieldRead struct {
	source   string
	path     []string
	possible bool // something could have had the field
	seen     bool
}

// DryRunEvent is one stored event. Events must arrive in position order.
type DryRunEvent struct {
	Position  orisun.Position
	EventType string
	// Data is required for events of type Rule.On, and for all events if
	// NeedsAllData.
	Data        string
	DateCreated string // as stored
	// Values aligns with DryRun.Keys.
	Values []DryRunValue
}

// DryRunKey is a field that the storage backend renders, so that a dry run sees
// the value that queries compare, even if the stored event repeats the field.
type DryRunKey struct {
	Field string
	// JSON asks for the stored JSON instead of the text that equality compares:
	// limits treat "9" and 9 differently. The field is then application data.
	JSON bool
}

// DryRunValue is a field as the storage backend renders it. Found is false for a
// missing or null field, which matches nothing; as JSON, null may also be text.
type DryRunValue struct {
	Text  string
	Found bool
}

// NewDryRun prepares a pass over the $RuleDefined payload definition that keeps
// at most limit violations. The rule may call the functions of the active set.
func NewDryRun(active *Set, definition string, limit int) (*DryRun, error) {
	limit, err := PreviewLimit(limit)
	if err != nil {
		return nil, err
	}
	change, err := ParseNewChange(DefinedEventType, definition)
	if err != nil {
		return nil, statuscode.New(statuscode.InvalidArgument, err.Error())
	}
	if err := active.With(change).check(); err != nil {
		return nil, err
	}
	rule := change.rule
	run := &DryRun{rule: rule, active: active, limit: limit, ids: make(map[string]orisun.Position)}
	run.latest = make(map[string]*replayLookup, len(rule.find))
	for _, l := range rule.find {
		run.latest[l.name] = &replayLookup{patterns: run.prepare(l.patterns)}
	}
	keep := func(l *replayLookup, field string) {
		run.allData = run.allData || (field != eventTypeKey && field != dateCreatedKey)
		if !slices.Contains(l.fields, field) {
			l.fields = append(l.fields, field)
		}
	}
	for _, l := range rule.find {
		for _, p := range l.patterns {
			for _, t := range p {
				if t.operator != "" {
					keep(run.latest[l.name], t.key)
				}
			}
		}
	}
	_ = rule.visitExpressions(func(e *expression) error {
		if e.source == "" || e.local || rule.let[e.source] != nil {
			return nil
		}
		l := run.latest[e.source]
		if len(e.path) == 0 {
			if l != nil {
				l.whole, run.allData = true, true
			}
			return nil
		}
		if l != nil {
			for steps := range e.path {
				keep(l, strings.Join(e.path[:steps+1], "."))
			}
		}
		// A sum without its field is an error, so only references can go unnoticed.
		read := fieldRead{source: e.source, path: e.path}
		if e.operator == reference && !slices.ContainsFunc(run.reads, func(other fieldRead) bool { return other.name() == read.name() }) {
			run.reads = append(run.reads, read)
		}
		return nil
	})
	return run, nil
}

func (r fieldRead) name() string { return r.source + "." + strings.Join(r.path, ".") }

// Rule returns the proposed rule.
func (d *DryRun) Rule() *Rule { return d.rule }

func (d *DryRun) prepare(patterns []pattern) []replayPattern {
	prepared := make([]replayPattern, len(patterns))
	for i, terms := range patterns {
		prepared[i] = replayPattern{terms: terms, keys: make([]int, len(terms)), latest: make(map[string][]candidate)}
		for j, t := range terms {
			key := DryRunKey{Field: t.key, JSON: t.operator != ""}
			prepared[i].limited = prepared[i].limited || key.JSON
			index := slices.Index(d.keys, key)
			if index < 0 {
				index = len(d.keys)
				d.keys = append(d.keys, key)
			}
			prepared[i].keys[j] = index
		}
	}
	return prepared
}

// Keys lists the fields that Observe needs from every event.
func (d *DryRun) Keys() []DryRunKey { return d.keys }

// NeedsAllData reports whether the rule reads fields of the events it finds, and
// so whether Observe needs the data of every event.
func (d *DryRun) NeedsAllData() bool { return d.allData }

// Criteria selects every event that can affect the result. Nil selects all
// events, including system events.
func (d *DryRun) Criteria() []orisun.ReadCriterion {
	criteria := []orisun.ReadCriterion{{Tags: []orisun.ReadTag{{Key: eventTypeKey, Value: d.rule.on}}}}
	for _, l := range d.rule.find {
		for _, terms := range l.patterns {
			var criterion orisun.ReadCriterion
			for _, t := range terms {
				if t.value == nil {
					criterion.Tags = append(criterion.Tags, orisun.ReadTag{Key: t.key, Value: t.literal, Operator: t.operator})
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
			key, limited, ok := p.stored(event.Values)
			if !ok {
				continue
			}
			if found == nil {
				var err error
				if found, err = l.record(event, d.allData); err != nil {
					return err
				}
			}
			if p.limited {
				p.latest[key] = append(p.latest[key], candidate{event: found, limited: limited})
			} else {
				p.latest[key] = []candidate{{event: found}}
			}
		}
	}
	return nil
}

// record keeps only what expressions can read, because a dry run holds one
// record for every distinct value in history.
func (l *replayLookup) record(event DryRunEvent, readsData bool) (*record, error) {
	data := event.Data
	if !readsData {
		data = ""
	}
	full, err := newRecord(event.EventType, strings.Clone(event.DateCreated), data)
	if err == nil {
		full.position = event.Position
	}
	if err != nil || !readsData || l.whole {
		return full, err
	}
	kept := &record{eventType: full.eventType, position: full.position, members: make(map[string]string, len(l.fields))}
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
			result.UnseenFields = append(result.UnseenFields, read.name())
		}
	}
	return result
}

func (d *DryRun) judge(event DryRunEvent) error {
	judged, err := newRecord(event.EventType, event.DateCreated, event.Data)
	if err != nil {
		return err
	}
	d.track(requestName, judged)
	if each := d.rule.each; each != nil {
		if items, err := judged.objects(each.list); err == nil {
			for _, item := range items {
				d.track(each.name, item)
			}
		}
	}
	if err := d.checkIdentity(judged, event.Position); err != nil {
		return err
	}
	_, _, err = answer([]*Rule{d.rule}, judged, func(_ *Rule, l *lookup, criteria []criterion) (*record, error) {
		var latest *record
		for _, c := range criteria {
			p := d.latest[l.name].patterns[c.index]
			candidates := p.latest[c.expressionKey()]
			for i := len(candidates) - 1; i >= 0; i-- {
				if latest != nil && candidates[i].event.position.PreparePosition <= latest.position.PreparePosition {
					break
				}
				within, err := c.withinLimits(candidates[i].limited)
				if err != nil {
					return nil, err
				}
				if within {
					latest = candidates[i].event
					break
				}
			}
		}
		if err := checkLimits(criteria, latest); err != nil {
			return nil, d.rule.violation("", fmt.Sprintf("lookup %q: %v", l.name, err))
		}
		if latest != nil {
			d.track(l.name, latest)
		}
		return latest, nil
	}, d.active.newWork(event.DateCreated))
	return err
}

// checkIdentity reports a request whose id the log already holds. Whether it was
// an exact repeat does not matter: once the rule is active, neither is stored.
func (d *DryRun) checkIdentity(request *record, position orisun.Position) error {
	if d.rule.id == "" {
		return nil
	}
	id, err := d.rule.identity(request)
	if err != nil {
		return err
	}
	text := id.values[1]
	if first, used := d.ids[text]; used {
		return d.rule.violation("", fmt.Sprintf("%s %q is already used at position (%d, %d)", d.rule.id, text, first.CommitPosition, first.PreparePosition))
	}
	d.ids[strings.Clone(text)] = position
	return nil
}

func (d *DryRun) track(source string, from *record) {
	for i := range d.reads {
		if read := &d.reads[i]; read.source == source {
			if read.possible = true; !read.seen {
				found, err := follow(from, read.path)
				read.seen = found != nil || err != nil || (len(read.path) == 1 && from.members[read.path[0]] != "")
			}
		}
	}
}

// requiresEventType reports whether the bound criterion names an event type,
// without which it cannot match system events.
func (p replayPattern) requiresEventType() bool {
	return slices.ContainsFunc(p.terms, func(t term) bool { return t.key == eventTypeKey && t.operator == "" })
}

// stored returns the expression values under which an event matches, and the
// fields to hold against limits. It reports false when the event cannot match
// the pattern at all.
func (p replayPattern) stored(values []DryRunValue) (_ string, limited []string, matches bool) {
	var key strings.Builder
	for i, t := range p.terms {
		value := values[p.keys[i]]
		if t.operator != "" {
			if !value.Found || value.Text == "null" {
				return "", nil, false
			}
			limited = append(limited, strings.Clone(value.Text))
			continue
		}
		if !value.Found || (t.value == nil && value.Text != t.literal) {
			return "", nil, false
		}
		if t.value != nil {
			appendKey(&key, value.Text)
		}
	}
	return key.String(), limited, true
}

// expressionKey identifies the same values in a criterion.
func (c criterion) expressionKey() string {
	var key strings.Builder
	for i, t := range c.terms {
		if t.value != nil && t.operator == "" {
			appendKey(&key, c.values[i])
		}
	}
	return key.String()
}

// withinLimits compares stored fields with the terms that are not equalities.
func (c criterion) withinLimits(stored []string) (bool, error) {
	for i, t := range c.terms {
		if t.operator == "" {
			continue
		}
		if within, err := textMatches(stored[0], c.values[i], t.operator); !within || err != nil {
			return false, err
		}
		stored = stored[1:]
	}
	return true, nil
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
