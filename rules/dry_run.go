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
	rule     *Rule
	keys     []string
	latest   []replayPattern
	outcomes []replayPattern
	limit    int
	result   DryRunResult
}

// replayPattern records the latest event for each combination of values that
// the pattern's references can take.
type replayPattern struct {
	terms  pattern
	keys   []int // index of each term's key in DryRun.keys
	latest map[string]orisun.Position
}

// DryRunEvent is one stored event. Events must arrive in position order.
type DryRunEvent struct {
	Position  orisun.Position
	EventType string
	// Data is required only for events of type Rule.On.
	Data string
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
	run.latest = run.prepare(rule.latest)
	run.outcomes = run.prepare(rule.outcomes)
	return run, nil
}

// Rule returns the proposed rule.
func (d *DryRun) Rule() *Rule { return d.rule }

func (d *DryRun) prepare(patterns []pattern) []replayPattern {
	prepared := make([]replayPattern, len(patterns))
	for i, terms := range patterns {
		prepared[i] = replayPattern{terms: terms, keys: make([]int, len(terms)), latest: make(map[string]orisun.Position)}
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

// Criteria selects every event that can affect the result. Nil selects all
// events, including system events.
func (d *DryRun) Criteria() []orisun.ReadCriterion {
	criteria := []orisun.ReadCriterion{{Tags: []orisun.ReadTag{{Key: eventTypeKey, Value: d.rule.on}}}}
	for _, terms := range d.rule.latest {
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
	return criteria
}

// Observe judges one event, then adds it to the history of later ones.
func (d *DryRun) Observe(event DryRunEvent) error {
	if event.EventType == d.rule.on {
		d.result.Evaluated++
		if err := d.judge(event.Data); err != nil {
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
	for _, patterns := range [][]replayPattern{d.latest, d.outcomes} {
		for _, p := range patterns {
			if system && !p.requiresEventType() {
				continue
			}
			if key, ok := p.storedKey(event.Values); ok {
				p.latest[key] = event.Position
			}
		}
	}
	return nil
}

// Result returns the outcome for the events observed so far.
func (d *DryRun) Result() DryRunResult { return d.result }

func (d *DryRun) judge(data string) error {
	fields, err := d.rule.referencedFields(data)
	if err != nil {
		return err
	}
	lookup := func(patterns []replayPattern) func() (orisun.Position, error) {
		return func() (orisun.Position, error) {
			latest := orisun.NotExistsPosition()
			for _, p := range patterns {
				if position, ok := p.latest[p.boundKey(fields)]; ok && position.PreparePosition > latest.PreparePosition {
					latest = position
				}
			}
			return latest, nil
		}
	}
	return d.rule.evaluate(lookup(d.latest), lookup(d.outcomes))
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
