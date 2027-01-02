package rules

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// FoundEvent is an event returned by a lookup.
type FoundEvent struct {
	Position    orisun.Position
	EventType   string
	Data        string
	DateCreated string // as stored
}

// Find returns the latest event matching any of the criteria, or nil. Criteria
// are never empty. All lookups for one save must observe the log as it was
// before that save.
type Find func(criteria []orisun.ReadCriterion) (*FoundEvent, error)

// Request is an event as a caller sent it. Data must be a valid JSON object.
type Request struct {
	EventType string
	Data      string
	// Change is set for definitions.
	Change *Change
	// NeedsRule refuses the save unless a rule applies to the event.
	NeedsRule bool
}

// Fact is an event that a rule records because of a request.
type Fact struct {
	EventType string
	Data      string
	// Change is set for definitions.
	Change *Change
	rule   *Rule
}

// Answer applies the active rules to a save. It returns the facts to store
// directly after each request, or a FAILED_PRECONDITION error naming the rule
// that refuses the save. A request that cannot be shown to obey a rule breaks it.
// A request without the form of its type is an INVALID_ARGUMENT error instead.
//
// Each request sees the requests before it and their facts. The rules for one
// request all see the log as it was before that request.
func (s *Set) Answer(requests []Request, dateCreated string, find Find) ([][]Fact, error) {
	answers := make([][]Fact, len(requests))
	save := &pendingSave{dateCreated: dateCreated, find: find}
	work := s.newWork(dateCreated)
	var changes []Change
	for i, request := range requests {
		if err := s.CheckSender(request.EventType); err != nil {
			return nil, err
		}
		if request.Change != nil {
			changes = append(changes, *request.Change)
		}
		applied := false
		if active := s.For(request.EventType); len(active) > 0 || s != nil && s.types[request.EventType] != nil {
			judged, err := newRecord(request.EventType, dateCreated, request.Data)
			if err != nil {
				return nil, err
			}
			if err := s.checkType(judged, work); err != nil {
				return nil, err
			}
			if err := save.checkIdentity(active, judged); err != nil {
				return nil, err
			}
			if answers[i], applied, err = answer(active, judged, save.lookup, work); err != nil {
				return nil, err
			}
		}
		if request.NeedsRule && !applied {
			return nil, statuscode.WithReason(statuscode.FailedPrecondition, statuscode.ReasonRuleMissing, map[string]string{"event_type": request.EventType},
				fmt.Sprintf("%s needs a rule, and no rule of this boundary applies to it", request.EventType))
		}
		for _, fact := range answers[i] {
			if fact.Change != nil {
				changes = append(changes, *fact.Change)
			}
		}
		save.add(request, answers[i])
	}
	if len(changes) > 0 {
		next := s.With(changes...)
		if err := next.check(); err != nil {
			return nil, err
		}
		for _, change := range changes {
			if change.view != nil {
				if err := next.checkView(change.view); err != nil {
					return nil, err
				}
			}
		}
	}
	return answers, nil
}

// Changes lists the definitions of an accepted save in log order. The save takes
// the positions from first to last.
func Changes(requests []Request, facts [][]Fact, first, last int64) (changes []Change) {
	position := first
	next := func(change *Change) {
		if change != nil {
			changes = append(changes, change.At(orisun.Position{CommitPosition: last, PreparePosition: position}))
		}
		position++
	}
	for i := range requests {
		next(requests[i].Change)
		for _, fact := range facts[i] {
			next(fact.Change)
		}
	}
	return changes
}

// CheckSender returns an error for a type that only rules may record. Answer
// includes it.
func (s *Set) CheckSender(eventType string) error {
	if s == nil {
		return nil
	}
	if rule, ok := s.recorded[eventType]; ok {
		return violation(rule, eventType, "", "callers cannot save this type, because rules record it")
	}
	return nil
}

// pendingSave is the part of a save that has been judged but not stored.
type pendingSave struct {
	dateCreated string
	find        Find
	events      []Request
	index       eventIndex // of events, filled when a lookup first needs it
}

func (p *pendingSave) add(request Request, facts []Fact) {
	p.events = append(p.events, request)
	for _, fact := range facts {
		p.events = append(p.events, Request{EventType: fact.EventType, Data: fact.Data})
	}
}

func (p *pendingSave) latest(criteria []criterion) (*record, error) {
	for i := len(p.index.events); i < len(p.events); i++ {
		parsed, err := newRecord(p.events[i].EventType, p.dateCreated, p.events[i].Data)
		if err != nil {
			return nil, err
		}
		parsed.pending = true
		p.index.add(parsed)
	}
	latest, err := p.index.latest(criteria)
	if latest < 0 {
		return nil, err
	}
	return p.index.events[latest], nil
}

func (p *pendingSave) lookup(rule *Rule, l *lookup, criteria []criterion) (*record, error) {
	event, err := p.latest(criteria)
	if err != nil {
		return nil, rule.violation("", fmt.Sprintf("lookup %q cannot be answered: %v", l.name, err))
	}
	if event == nil {
		if event, err = p.find.record(criteria); err != nil {
			return nil, err
		}
	}
	if err := checkLimits(criteria, event); err != nil {
		return nil, rule.violation("", fmt.Sprintf("lookup %q: %v", l.name, err))
	}
	return event, nil
}

// record returns what a lookup found as expressions see it.
func (f Find) record(criteria []criterion) (*record, error) {
	query := make([]orisun.ReadCriterion, len(criteria))
	for i, c := range criteria {
		query[i] = c.query()
	}
	found, err := f(query)
	if err != nil || found == nil {
		return nil, err
	}
	event, err := newRecord(found.EventType, found.DateCreated, found.Data)
	if err == nil {
		event.position = found.Position
	}
	return event, err
}

// finder answers one lookup.
type finder func(rule *Rule, l *lookup, criteria []criterion) (*record, error)

// run is one execution of a rule: for the request, an item, or a group.
type run struct {
	rule    *Rule
	lookups [][]criterion // aligned with rule.find
	facts   []Fact
	applied bool // false if when left the request out
}

// answer also reports whether any rule applied.
func answer(active []*Rule, request *record, find finder, work *work) (facts []Fact, applied bool, err error) {
	var runs []run
	recording := 0
	for _, rule := range active {
		groups, err := rule.groups(request)
		if err != nil {
			return nil, false, rule.violation("", err.Error())
		}
		for _, item := range groups {
			next, err := rule.run(rule.scope(request, item, work), find)
			if err != nil {
				return nil, false, err
			}
			applied = applied || next.applied
			if len(next.facts) > 0 {
				recording++
			}
			runs = append(runs, next)
		}
	}
	if recording == 0 {
		return nil, applied, nil
	}
	if recording > 1 {
		if err := checkConflicts(runs); err != nil {
			return nil, false, err
		}
	}
	for _, r := range runs {
		facts = append(facts, r.facts...)
	}
	return facts, applied, nil
}

// groups lists what the rule runs for. A nil group is the request itself.
func (r *Rule) groups(request *record) ([]*group, error) {
	if r.each == nil {
		return []*group{nil}, nil
	}
	items, err := request.objects(r.each.list)
	if err != nil {
		return nil, err
	}
	var groups []*group
	if r.each.by == "" {
		for _, item := range items {
			groups = append(groups, &group{name: r.each.name, items: []*record{item}})
		}
		return groups, nil
	}
	byKey := make(map[string]*group)
	for i, item := range items {
		key, err := item.field(r.each.by)
		var text string
		if err == nil && key == nil {
			err = fmt.Errorf("field %q is missing", r.each.by)
		}
		if err == nil {
			text, err = textOf(key)
		}
		if err != nil {
			return nil, fmt.Errorf("%q item %d: %w", r.each.list, i+1, err)
		}
		of := byKey[text]
		if of == nil {
			of = &group{name: r.each.name, by: r.each.by, key: key}
			byKey[text], groups = of, append(groups, of)
		} else if isText(of.key) != isText(key) {
			// Choosing one would make the result depend on the order of items.
			return nil, fmt.Errorf("%q item %d: field %q is text in some items and not in others", r.each.list, i+1, r.each.by)
		}
		of.items = append(of.items, item)
	}
	for text, of := range byKey {
		if isText(of.key) {
			// One spelling, whichever item came first.
			encoded, err := json.Marshal(text)
			if err != nil {
				return nil, err
			}
			of.key = scalar(encoded)
		}
	}
	return groups, nil
}

func isText(v value) bool {
	raw, ok := v.(scalar)
	return ok && raw[0] == '"'
}

func (r *Rule) scope(request *record, item *group, work *work) *scope {
	return &scope{
		work: work, rule: r, request: request, item: item,
		found: make(map[string]*record, len(r.find)), steps: make(map[string]step, len(r.let)),
	}
}

func (r *Rule) run(s *scope, find finder) (run, error) {
	result := run{rule: r, lookups: make([][]criterion, len(r.find))}
	for i := range r.find {
		criteria, err := r.find[i].bind(s)
		if err != nil {
			return run{}, r.violation("", fmt.Sprintf("lookup %q: %v", r.find[i].name, err))
		}
		result.lookups[i] = criteria
		if err := r.lookUp(s, i, criteria, find); err != nil {
			return run{}, err
		}
	}
	if r.when != nil {
		applies, err := r.when.holds(s)
		if err != nil {
			return run{}, r.violation("", fmt.Sprintf("cannot decide when it applies: %v%s", err, r.evidence(s)))
		}
		if !applies {
			return result, nil
		}
	}
	result.applied = true
	for _, requirement := range r.require {
		held, err := requirement.condition.holds(s)
		if err != nil {
			return run{}, r.violation(requirement.name, fmt.Sprintf("%q cannot be checked: %v", requirement.name, err))
		}
		if !held {
			return run{}, r.violation(requirement.name, fmt.Sprintf("%q does not hold%s", requirement.name, r.evidence(s)))
		}
	}
	for i := range r.record {
		data, requirement, err := r.record[i].data(s)
		if err != nil {
			return run{}, r.violation(requirement, fmt.Sprintf("cannot record %s: %v", r.record[i].eventType, err))
		}
		fact := Fact{EventType: r.record[i].eventType, Data: data, rule: r}
		if IsDefinition(fact.EventType) {
			change, err := ParseNewChange(fact.EventType, data)
			if err != nil {
				return run{}, r.violation("", fmt.Sprintf("cannot record %s: %v", fact.EventType, err))
			}
			fact.Change = &change
		}
		result.facts = append(result.facts, fact)
	}
	return result, nil
}

// lookUp answers one lookup. Without criteria it finds nothing, because it
// depends on another that found nothing.
func (r *Rule) lookUp(s *scope, i int, criteria []criterion, find finder) (err error) {
	l := &r.find[i]
	s.found[l.name] = nil
	if len(criteria) > 0 {
		s.found[l.name], err = find(r, l, criteria)
	}
	return err
}

// data works out a fact and holds it against its type. If the type declares a
// field optional, a missing value leaves the field out.
func (r *recording) data(s *scope) (_, requirement string, err error) {
	if r.whole != nil {
		data, err := r.wholeData(s)
		return data, "", err
	}
	typed := s.work.types[r.eventType]
	var data strings.Builder
	data.WriteByte('{')
	for i := range r.fields {
		a := &r.fields[i]
		var field *form
		if typed != nil {
			field = typed.is.fields[a.field]
		}
		v, err := a.value.value(s)
		if err == nil && v == nil {
			if field != nil && field.optional {
				continue
			}
			err = a.value.missing(s)
		}
		if err == nil {
			if data.Len() > 1 {
				data.WriteByte(',')
			}
			if err = writeName(&data, a.field); err == nil {
				err = write(&data, field.written(v), s.work, 0)
			}
		}
		if err != nil {
			return "", "", &fieldError{a.field, err}
		}
	}
	data.WriteByte('}')
	if typed != nil {
		fact, err := newRecord(r.eventType, s.work.created, data.String())
		if err != nil {
			return "", "", err
		}
		if requirement, err := typed.check(fact, s.work); err != nil {
			return "", requirement, err
		}
	}
	return data.String(), "", nil
}

func (r *recording) wholeData(s *scope) (string, error) {
	v, err := r.whole.present(s)
	if err != nil {
		return "", err
	}
	var data strings.Builder
	if err := write(&data, v, s.work, 0); err != nil {
		return "", err
	}
	if !strings.HasPrefix(data.String(), "{") {
		return "", errors.New(wholeKey + " must give an object")
	}
	return data.String(), eventdata.ValidateObject(data.String())
}

// checkConflicts refuses facts whose order would matter. Every run started from
// the same state, so if one lookup matches facts of two runs, each fact ignores
// the other, and the later one would silently win.
func checkConflicts(runs []run) error {
	var facts eventIndex
	var recordedBy []int // the run of each fact
	for i := range runs {
		for _, fact := range runs[i].facts {
			parsed, err := newRecord(fact.EventType, "", fact.Data)
			if err != nil {
				return err
			}
			facts.add(parsed)
			recordedBy = append(recordedBy, i)
		}
	}
	for i := range runs {
		for j, criteria := range runs[i].lookups {
			first, second := -1, -1
			for _, c := range criteria {
				byValue, uncertain := facts.candidates(c)
				for _, candidates := range [][]int{byValue, uncertain} {
					for _, candidate := range candidates {
						matched, err := c.matches(facts.events[candidate])
						if err != nil {
							return runs[i].rule.violation("", fmt.Sprintf("lookup %q: %v", runs[i].rule.find[j].name, err))
						}
						if by := recordedBy[candidate]; matched && first < 0 {
							first = by
						} else if matched && by != first {
							second = by
						}
						if second >= 0 {
							return runs[i].rule.conflict(&runs[i].rule.find[j], runs[min(first, second)].rule, runs[max(first, second)].rule)
						}
					}
				}
			}
		}
	}
	return nil
}

func (r *Rule) conflict(l *lookup, first, second *Rule) error {
	who := fmt.Sprintf("rules %q and %q each record", first.name, second.name)
	if first == second {
		who = fmt.Sprintf("rule %q records, for more than one item,", first.name)
	}
	return r.violation("", fmt.Sprintf("%s an event that lookup %q finds, so the result would depend on their order", who, l.name))
}

// criterion is a pattern with a value for every term.
type criterion struct {
	index  int // of the pattern in its lookup
	terms  pattern
	values []string
}

// bind leaves out patterns that need something an earlier lookup did not find,
// because a missing value equals nothing. The request and its items must have the
// fields that a lookup uses. An event that a view applies need not: it was
// accepted long ago, and may lack what is optional.
func (l *lookup) bind(s *scope) ([]criterion, error) {
	criteria := make([]criterion, 0, len(l.patterns))
	for i, p := range l.patterns {
		values, err := p.values(s)
		if errors.Is(err, errFoundNothing) {
			continue
		}
		if err != nil {
			return nil, err
		}
		criteria = append(criteria, criterion{index: i, terms: p, values: values})
	}
	return criteria, nil
}

var errFoundNothing = errors.New("there is no value to look for")

// values works out what each term compares with.
func (p pattern) values(s *scope) ([]string, error) {
	values := make([]string, len(p))
	for i, t := range p {
		if t.value == nil {
			values[i] = t.literal
			continue
		}
		v, err := t.value.present(s)
		if why := (*absent)(nil); errors.As(err, &why) && (s.rule.rows != nil || t.fromLookup && why.cause != absentField) {
			return nil, errFoundNothing
		}
		if err != nil {
			return nil, err
		}
		if t.operator != "" {
			err = checkLimit(v)
		}
		if err == nil {
			values[i], err = textOf(v)
		}
		if err != nil {
			return nil, t.value.describe(err)
		}
	}
	return values, nil
}

// checkLimit accepts what every database can put in order. Queries compare text
// by its characters, which suits dates but not numbers: "9" would follow "10".
func checkLimit(v value) error {
	switch limit := v.(type) {
	case day:
		return nil
	case *number:
		if !limit.text && limit.places == 0 {
			return nil
		}
	case scalar:
		if limit[0] != '"' {
			_, err := numberOf(v)
			return err
		}
		if _, err := dateOf(v); err == nil {
			return nil
		}
	}
	return errors.New("must be a date or a JSON number to limit a lookup; numbers in text cannot be put in order")
}

// checkLimits refuses an event whose field cannot be put in order, instead of
// trusting the order in which a database put it.
func checkLimits(criteria []criterion, event *record) error {
	if event == nil {
		return nil
	}
	for _, c := range criteria {
		for i, t := range c.terms {
			if t.operator == "" {
				continue
			}
			found, err := event.field(t.key)
			if err != nil {
				return err
			}
			if found == nil {
				continue // found by another criterion
			}
			err = checkLimit(found)
			if err == nil && isText(found) != isDate(c.values[i]) {
				err = fmt.Errorf("cannot be compared with %s", c.values[i])
			}
			if err != nil {
				return fmt.Errorf("field %q of the event it finds: %w", t.key, err)
			}
		}
	}
	return nil
}

func (c criterion) query() orisun.ReadCriterion {
	query := orisun.ReadCriterion{Tags: make([]orisun.ReadTag, len(c.terms))}
	for i, t := range c.terms {
		query.Tags[i] = orisun.ReadTag{Key: t.key, Value: c.values[i], Operator: t.operator}
	}
	return query
}

// matches compares an event that is not stored yet, as a query would once it is.
// It returns an error where backends render a stored value differently and the
// answer depends on it.
func (c criterion) matches(r *record) (bool, error) {
	namesType := false
	var uncertain error
	for i, t := range c.terms {
		if t.key == eventTypeKey {
			matched, err := textMatches(r.members[eventTypeKey], c.values[i], t.operator)
			if !matched || err != nil {
				return false, err
			}
			namesType = namesType || t.operator == ""
			continue
		}
		raw, ok := r.members[t.key]
		if !ok || raw == "null" {
			return false, nil
		}
		matched, err := false, errors.New("is repeated")
		if raw != "" {
			matched, err = textMatches(raw, c.values[i], t.operator)
		}
		if err != nil {
			uncertain = fmt.Errorf("field %q of %s in the same save %w", t.key, r.eventType, err)
		} else if !matched {
			return false, nil
		}
	}
	if !namesType && orisun.IsSystemEventType(r.eventType) {
		return false, nil
	}
	return uncertain == nil, uncertain
}

// textMatches applies the operator of a query tag to a field as written.
func textMatches(raw, text, operator string) (bool, error) {
	if operator == "" {
		return textEquals(raw, text)
	}
	order := 0
	switch {
	case raw[0] == '"':
		var written string
		if err := json.Unmarshal([]byte(raw), &written); err != nil {
			return false, err
		}
		order = strings.Compare(written, text)
	case raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9'):
		var comparable bool
		if order, comparable = eventdata.CompareJSONNumbers(raw, text); !comparable {
			return false, nil
		}
	default:
		return false, nil
	}
	switch operator {
	case "lte":
		return order <= 0, nil
	case "gte":
		return order >= 0, nil
	}
	return false, fmt.Errorf("cannot be compared by %q", operator)
}

func textEquals(raw, text string) (bool, error) {
	if value, err := scalarText(raw); err == nil {
		return value == text, nil
	}
	switch raw[0] {
	case '"':
		var value string
		err := json.Unmarshal([]byte(raw), &value)
		return value == text, err
	case '{', '[':
		if text == "" || text[0] != raw[0] {
			return false, nil
		}
	default:
		if _, err := strconv.ParseFloat(text, 64); err != nil {
			return false, nil
		}
	}
	return false, errors.New("must be a string, boolean, or plain integer to be compared")
}

// recordedByKey names the rule that recorded a fact in the fact's metadata.
const recordedByKey = "$recorded_by"

// Metadata returns the metadata to store with the fact: the fields of the
// request's metadata, and the rule that recorded the fact.
func (f Fact) Metadata(request string) (string, error) {
	source, err := json.Marshal(struct {
		Rule string `json:"rule"`
		orisun.Position
	}{f.rule.name, f.rule.position})
	if err != nil {
		return "", err
	}
	metadata := `{"` + recordedByKey + `":` + string(source)
	// Metadata can be any JSON value. Only an object has fields to pass on.
	if body, isObject := strings.CutPrefix(request, "{"); isObject {
		if body = strings.TrimLeft(body, " \t\r\n"); body != "}" {
			return metadata + "," + body, nil
		}
	}
	return metadata + "}", nil
}

// ValidateMetadata refuses metadata in which a caller claims that a rule
// recorded the event. The metadata must be valid JSON.
func ValidateMetadata(metadata string) error {
	metadata = strings.TrimLeft(metadata, " \t\r\n")
	claimed, err := isFact(metadata)
	if err == nil && claimed {
		err = statuscode.Errorf(statuscode.InvalidArgument, "metadata field %q is reserved for events that rules record", recordedByKey)
	}
	return err
}

// evidence names the events that a decision was based on.
func (r *Rule) evidence(s *scope) string {
	var text strings.Builder
	for _, l := range r.find {
		switch found := s.found[l.name]; {
		case found == nil:
			fmt.Fprintf(&text, "; no earlier event matches %q", l.name)
		case found.pending:
			fmt.Fprintf(&text, "; the latest %q event is earlier in this save", l.name)
		default:
			fmt.Fprintf(&text, "; the latest %q event is at position (%d, %d)", l.name, found.position.CommitPosition, found.position.PreparePosition)
		}
	}
	return text.String()
}

func (r *Rule) violation(requirement, reason string) error {
	return violation(r.name, r.on, requirement, reason)
}

// violation is the error for a request that a rule does not allow. It differs
// from a stale CCC observation, which asks the caller to reload and decide again.
func violation(rule, eventType, requirement, reason string) error {
	metadata := map[string]string{"rule": rule, "event_type": eventType}
	if requirement != "" {
		metadata["requirement"] = requirement
	}
	return statuscode.WithReason(statuscode.FailedPrecondition, statuscode.ReasonRuleViolation, metadata,
		fmt.Sprintf("rule %q refuses %s: %s", rule, eventType, reason))
}
