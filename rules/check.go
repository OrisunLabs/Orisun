package rules

import (
	"fmt"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/orisun"
)

// LatestPosition returns the position of the latest event matching any of the
// criteria, or orisun.NotExistsPosition. Criteria are never empty.
type LatestPosition func(criteria []orisun.ReadCriterion) (orisun.Position, error)

// Check is a rule bound to one event about to be saved.
type Check struct {
	rule     *Rule
	latest   []orisun.ReadCriterion
	outcomes []orisun.ReadCriterion
}

// Bind fills the rule's references from the data of an event whose type is
// Rule.On. Data must be a valid JSON object. An event that lacks a referenced
// field cannot be shown to obey the rule, so it is a violation.
func (r *Rule) Bind(data string) (Check, error) {
	fields, err := r.referencedFields(data)
	if err != nil {
		return Check{}, err
	}
	check := Check{rule: r}
	for _, context := range r.latest {
		// A single pattern has one term per key and cannot contradict itself.
		criterion, _ := context.bind(fields)
		check.latest = append(check.latest, criterion)
	}
	for _, outcome := range r.outcomes {
		if criterion, ok := outcome.bind(fields); ok {
			check.outcomes = append(check.outcomes, criterion)
		}
	}
	return check, nil
}

// RejectIf reports whether the event is rejected when the latest match satisfies
// an outcome, rather than when it does not.
func (c Check) RejectIf() bool { return c.rule.rejectIf }

// Latest returns the criteria whose latest match the rule judges.
func (c Check) Latest() []orisun.ReadCriterion { return c.latest }

// Outcomes returns the criteria matching the same events restricted to those
// that satisfy an outcome. None means that no event can.
func (c Check) Outcomes() []orisun.ReadCriterion { return c.outcomes }

// Violation is the error for an event that broke the rule, given the position
// of the latest match or orisun.NotExistsPosition. Backends that decide in the
// database use it to report exactly what Evaluate would.
func (c Check) Violation(latest orisun.Position) error { return c.rule.violationAt(latest) }

// Evaluate reports a violation as a FAILED_PRECONDITION error naming the rule.
// Both lookups must observe the same state.
func (c Check) Evaluate(latestPosition LatestPosition) error {
	return c.rule.evaluate(
		func() (orisun.Position, error) { return latestPosition(c.latest) },
		func() (orisun.Position, error) {
			// Every outcome contradicted its context, so no event satisfies one.
			if len(c.outcomes) == 0 {
				return orisun.NotExistsPosition(), nil
			}
			return latestPosition(c.outcomes)
		},
	)
}

// evaluate decides from the latest event matching the context and the latest
// one that also satisfies an outcome.
func (r *Rule) evaluate(latestMatch, latestOutcome func() (orisun.Position, error)) error {
	latest, err := latestMatch()
	if err != nil {
		return err
	}
	if latest == orisun.NotExistsPosition() {
		if r.rejectIf {
			return nil
		}
		return r.violationAt(latest)
	}
	// The latest match satisfies an outcome exactly when it is also the latest
	// event that matches both.
	outcome, err := latestOutcome()
	if err != nil {
		return err
	}
	if (outcome == latest) == r.rejectIf {
		return r.violationAt(latest)
	}
	return nil
}

func (r *Rule) violationAt(latest orisun.Position) error {
	if latest == orisun.NotExistsPosition() {
		return r.violation("no earlier event allows it")
	}
	return r.violation(fmt.Sprintf("the latest matching event is at position (%d, %d)",
		latest.CommitPosition, latest.PreparePosition))
}

// referencedFields reads the event fields that the rule refers to.
func (r *Rule) referencedFields(data string) (map[string]string, error) {
	fields := make(map[string]string)
	for _, patterns := range [][]pattern{r.latest, r.outcomes} {
		for _, terms := range patterns {
			for _, t := range terms {
				if t.fromEvent {
					fields[t.value] = ""
				}
			}
		}
	}
	found := make(map[string]struct{}, len(fields))
	var violation error
	err := eventdata.VisitRootMembers(data, func(key, value string) bool {
		if _, referenced := fields[key]; !referenced {
			return true
		}
		if _, repeated := found[key]; repeated {
			violation = r.violation(fmt.Sprintf("field %q is repeated", key))
			return false
		}
		found[key] = struct{}{}
		text, err := scalarText(value)
		if err != nil {
			violation = r.violation(fmt.Sprintf("field %q: %v", key, err))
			return false
		}
		fields[key] = text
		return true
	})
	if err != nil {
		return nil, err
	}
	if violation != nil {
		return nil, violation
	}
	for _, patterns := range [][]pattern{r.latest, r.outcomes} {
		for _, terms := range patterns {
			for _, t := range terms {
				if _, ok := found[t.value]; t.fromEvent && !ok {
					return nil, r.violation(fmt.Sprintf("field %q is missing", t.value))
				}
			}
		}
	}
	return fields, nil
}

// bind reports false when one key would have to equal two different values.
func (p pattern) bind(fields map[string]string) (orisun.ReadCriterion, bool) {
	values := make(map[string]string, len(p))
	criterion := orisun.ReadCriterion{Tags: make([]orisun.ReadTag, 0, len(p))}
	for _, t := range p {
		value := t.value
		if t.fromEvent {
			value = fields[t.value]
		}
		if existing, ok := values[t.key]; ok {
			if existing != value {
				return orisun.ReadCriterion{}, false
			}
			continue
		}
		values[t.key] = value
		criterion.Tags = append(criterion.Tags, orisun.ReadTag{Key: t.key, Value: value})
	}
	return criterion, true
}
