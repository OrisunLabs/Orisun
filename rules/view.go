package rules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// rowName is what a view calls the row that it changes.
const rowName = "row"

// View is the data of a $ViewDefined event: rows that follow from the log. Its
// handlers say which rows an event changes, and how:
//
//	each, find, let  as in a rule, except that lookups see only events before this one
//	rows             the fields that name the rows; the whole key names one that need not exist
//	when             whether a row is changed
//	set              the fields to change; one without a value is taken away
//	remove           the row goes away instead
//
// Fields that the view derives are worked out from the row after every change.
//
// Applying the same events in the same order always gives the same rows, so a
// view can be thrown away and built again. It is immutable and safe for
// concurrent use.
type View struct {
	name     string
	key      []string
	indexes  [][]string
	handlers map[string][]*handler
	derive   []assignment
	derived  *Rule // the scope of derive
	// functions are those that existed when the view was defined.
	functions map[string]*Function
}

type handler struct {
	*Rule
	remove bool
	// whole is set if rows gives exactly the key.
	whole bool
}

func (v *View) Name() string { return v.name }

// Key lists the fields that identify a row.
func (v *View) Key() []string { return slices.Clone(v.key) }

// maxIndexFields is within what every database allows.
const maxIndexFields = 16

// Indexes lists the fields of each index that the view asks for.
func (v *View) Indexes() [][]string { return v.indexes }

// EventTypes lists the events that can change the view.
func (v *View) EventTypes() []string { return slices.Sorted(maps.Keys(v.handlers)) }

// ParseView reads the data of a $ViewDefined event.
func ParseView(data string) (*View, error) {
	view, err := parseView(data)
	if err != nil {
		return nil, fmt.Errorf("invalid view: %w", err)
	}
	return view, nil
}

func parseView(data string) (*View, error) {
	if !json.Valid([]byte(data)) {
		return nil, errors.New("view is not valid JSON")
	}
	view := &View{handlers: make(map[string][]*handler)}
	err := visitObject(data, func(key, value string) (err error) {
		switch key {
		case "view":
			view.name, err = parseName(value)
		case "key":
			view.key, err = parseRowFields(value)
		case "indexes":
			var lists []json.RawMessage
			if lists, err = parseArray(value); err != nil {
				break
			}
			for i, list := range lists {
				fields, err := parseRowFields(string(list))
				if err != nil {
					return fmt.Errorf("indexes: %d: %w", i+1, err)
				}
				if len(fields) > maxIndexFields {
					return fmt.Errorf("indexes: %d: an index has at most %d fields", i+1, maxIndexFields)
				}
				view.indexes = append(view.indexes, fields)
			}
		case "on":
			err = visitObject(value, func(eventType, value string) error {
				if eventType == "" {
					return errors.New("every event type needs a name")
				}
				if err := orisun.CheckEventType(eventType); err != nil {
					return err
				}
				items := []json.RawMessage{json.RawMessage(value)}
				if strings.HasPrefix(value, "[") {
					if items, err = parseArray(value); err != nil {
						return fmt.Errorf("%s: %w", eventType, err)
					}
				}
				for _, item := range items {
					h, err := parseHandler(eventType, string(item))
					if err != nil {
						return fmt.Errorf("%s: %w", eventType, err)
					}
					view.handlers[eventType] = append(view.handlers[eventType], h)
				}
				return nil
			})
		case "derive":
			view.derive, err = parseAssignments(value)
		default:
			return fmt.Errorf("unknown field %q", key)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if view.name == "" || len(view.key) == 0 || len(view.handlers) == 0 {
		return nil, errors.New("view, key, and on are required")
	}
	return view, view.validate()
}

func parseHandler(eventType, raw string) (*handler, error) {
	h := &handler{Rule: &Rule{on: eventType}}
	err := visitObject(raw, func(key, value string) (err error) {
		switch key {
		case "each":
			h.each, err = parseEach(value)
		case "find":
			h.find, err = parseLookups(value)
		case "let":
			h.let, err = parseSteps(value)
		case "when":
			var condition expression
			condition, err = parseCondition(value)
			h.when = &condition
		case "rows":
			if h.rows, err = parseAssignments(value); err == nil && len(h.rows) == 0 {
				err = errors.New("must name at least one field")
			}
			for i := range h.rows {
				if err == nil {
					err = h.rows[i].value.needs(kindSingle)
				}
			}
		case "set":
			var fields []assignment
			fields, err = parseAssignments(value)
			h.record = []recording{{fields: fields}}
		case "remove":
			h.remove, err = parseTrue(value)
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
	case h.rows == nil:
		return nil, errors.New("rows is required")
	case h.remove == (h.record != nil):
		return nil, errors.New("either set or remove is required")
	}
	return h, h.checkNames()
}

// CheckRowField refuses names that a JSON path of a database cannot hold.
func CheckRowField(field string) error {
	if strings.ContainsAny(field, "\"\\") {
		return fmt.Errorf("field %q cannot contain quotes or backslashes", field)
	}
	return validateField(field)
}

func parseAssignments(raw string) ([]assignment, error) {
	assignments := []assignment{}
	err := visitObject(raw, func(field, value string) error {
		if err := CheckRowField(field); err != nil {
			return err
		}
		parsed, err := parser{}.parse(value)
		if err != nil {
			return fmt.Errorf("field %q: %w", field, err)
		}
		assignments = append(assignments, assignment{field: field, value: parsed})
		return nil
	})
	return assignments, err
}

func parseRowFields(raw string) ([]string, error) {
	fields, err := parseNames(raw)
	for i := range fields {
		if err == nil {
			err = CheckRowField(fields[i])
		}
	}
	return fields, err
}

func (v *View) validate() error {
	derived := make(map[string]bool)
	for _, d := range v.derive {
		derived[d.field] = true
	}
	for _, field := range v.key {
		if derived[field] {
			return fmt.Errorf("derive: %q is part of the key", field)
		}
	}
	v.derived = &Rule{rows: []assignment{}}
	for i := range v.derive {
		d := &v.derive[i]
		err := d.value.visit(func(e *expression) error {
			if e.source == "" || e.local {
				return nil
			}
			if e.source != rowName {
				return fmt.Errorf("unknown name %q; only %q has a meaning here", e.source, rowName)
			}
			for steps := range e.path {
				if field := joined(e.path[:steps+1]); derived[field] {
					return fmt.Errorf("%q is derived, too", field)
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("derive: field %q: %w", d.field, err)
		}
	}
	for _, eventType := range v.EventTypes() {
		for _, h := range v.handlers[eventType] {
			if err := v.validateHandler(h, derived); err != nil {
				return fmt.Errorf("on: %s: %w", eventType, err)
			}
		}
	}
	return nil
}

func (v *View) validateHandler(h *handler, derived map[string]bool) error {
	named := make([]string, len(h.rows))
	for i := range h.rows {
		named[i] = h.rows[i].field
	}
	h.whole = len(named) == len(v.key) && !slices.ContainsFunc(named, func(field string) bool { return !slices.Contains(v.key, field) })
	if !h.whole && !v.hasIndexFor(named) {
		// Every such event would read the whole view.
		return fmt.Errorf("rows: an index that starts with %s is required, unless rows gives the whole key", quotedList(named))
	}
	for _, r := range h.record {
		for _, a := range r.fields {
			if slices.Contains(v.key, a.field) {
				return fmt.Errorf("set: %q is part of the key, which cannot change", a.field)
			}
			if derived[a.field] {
				return fmt.Errorf("set: %q is derived", a.field)
			}
		}
	}
	// The rows are chosen before any of them is known.
	usesRow := func(e *expression) bool { return h.uses(e, rowName, nil) }
	for _, l := range h.find {
		for _, p := range l.patterns {
			for _, t := range p {
				if t.value != nil && usesRow(t.value) {
					return fmt.Errorf("find: %q cannot depend on %q", l.name, rowName)
				}
			}
		}
	}
	for i := range h.rows {
		if usesRow(&h.rows[i].value) {
			return fmt.Errorf("rows: field %q cannot depend on %q", h.rows[i].field, rowName)
		}
	}
	return h.visitExpressions(func(e *expression) error {
		if e.operator == opNewID {
			return fmt.Errorf("%s would differ each time the view is built", opNewID)
		}
		return nil
	})
}

// uses reports whether an expression reads a name, directly or through let.
func (r *Rule) uses(e *expression, name string, seen []string) bool {
	found := false
	_ = e.visit(func(e *expression) error {
		if e.source == "" || e.local || slices.Contains(seen, e.source) {
			return nil
		}
		if step := r.let[e.source]; step != nil {
			seen = append(seen, e.source)
			found = found || r.uses(step, name, seen)
		}
		found = found || e.source == name
		return nil
	})
	return found
}

// hasIndexFor reports whether the key or an index starts with these fields, in
// any order.
func (v *View) hasIndexFor(fields []string) bool {
	return slices.ContainsFunc(append([][]string{v.key}, v.indexes...), func(index []string) bool {
		return len(index) >= len(fields) && !slices.ContainsFunc(index[:len(fields)], func(field string) bool { return !slices.Contains(fields, field) })
	})
}

func quotedList(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = fmt.Sprintf("%q", name)
	}
	return strings.Join(quoted, ", ")
}

// checkView holds a view against the functions and types that exist.
func (s *Set) checkView(v *View) error {
	caller := fmt.Sprintf("view %q", v.name)
	for i := range v.derive {
		if err := s.checkCallsOf(caller, &v.derive[i].value); err != nil {
			return err
		}
	}
	derived := &shapes{types: s.types, rule: v.derived}
	for i := range v.derive {
		if _, err := derived.infer(&v.derive[i].value, nil); err != nil {
			return statuscode.Errorf(statuscode.FailedPrecondition, "%s cannot work: derive: field %q: %v", caller, v.derive[i].field, err)
		}
	}
	for _, eventType := range v.EventTypes() {
		for _, h := range v.handlers[eventType] {
			if err := h.visitExpressions(func(e *expression) error { return s.checkCallsOf(caller, e) }); err != nil {
				return err
			}
			c := &shapes{types: s.types, rule: h.Rule, found: make(map[string]shape), steps: make(map[string]shape)}
			err := c.checkRule()
			for i := range h.rows {
				if err == nil {
					if _, err = c.inferKind(&h.rows[i].value, kindSingle, nil); err != nil {
						err = fmt.Errorf("rows: field %q: %w", h.rows[i].field, err)
					}
				}
			}
			if err != nil {
				return statuscode.Errorf(statuscode.FailedPrecondition, "%s does not fit the types it uses: on: %s: %v", caller, eventType, err)
			}
		}
	}
	return nil
}

// View reads a stored definition. The view keeps the functions of this Set.
func (s *Set) View(data string) (*View, error) {
	view, err := ParseView(data)
	if err == nil && s != nil {
		view.functions = s.functions
	}
	return view, err
}

// Row is a row as a backend stores it.
type Row struct {
	// Key is unique among the rows of a view.
	Key string
	// Data is the row as a JSON object.
	Data string
	// Order is a JSON object of text. It holds, for each field with a single
	// value, what stands for that value wherever rows are compared or put in
	// order, by plain comparison of bytes.
	Order string
}

// Rows are the stored rows of a view while one transaction changes them.
type Rows interface {
	// Get returns nil if there is no such row. Rows that are read have no Order.
	Get(key string) (*Row, error)
	// Match returns the rows in which every field has one of its texts in Order.
	Match(fields map[string][]string) ([]Row, error)
	Put(row Row) error
	Delete(key string) error
}

// ViewError is the reason why a view can never apply an event. Any other error
// can pass.
type ViewError struct{ reason error }

func (e *ViewError) Error() string { return e.reason.Error() }

// CannotApply reports that an event stops a view for good.
func CannotApply(event FoundEvent, err error) error {
	return &ViewError{fmt.Errorf("%s at position (%d, %d): %w", event.EventType, event.Position.CommitPosition, event.Position.PreparePosition, err)}
}

// Apply changes the rows as one event says. find must observe the log as it was
// before that event.
func (v *View) Apply(event FoundEvent, find Find, rows Rows) error {
	impossible := func(err error) error { return CannotApply(event, err) }
	handlers := v.handlers[event.EventType]
	if len(handlers) == 0 {
		return nil
	}
	applied, err := newRecord(event.EventType, event.DateCreated, event.Data)
	if err != nil {
		return impossible(err)
	}
	applied.position = event.Position
	var failed error // of the database
	finder := func(_ *Rule, l *lookup, criteria []criterion) (*record, error) {
		found, err := find.record(criteria)
		if err != nil {
			failed = err
			return nil, err
		}
		if err := checkLimits(criteria, found); err != nil {
			return nil, fmt.Errorf("lookup %q: %w", l.name, err)
		}
		return found, nil
	}
	work := &work{functions: v.functions, created: event.DateCreated}
	for _, h := range handlers {
		groups, err := h.groups(applied)
		if err != nil {
			return impossible(err)
		}
		for _, item := range groups {
			s := h.scope(applied, item, work)
			for i := range h.find {
				criteria, err := h.find[i].bind(s)
				if err == nil {
					err = h.lookUp(s, i, criteria, finder)
				}
				if failed != nil {
					return failed
				}
				if err != nil {
					return impossible(fmt.Errorf("find: %q: %w", h.find[i].name, err))
				}
			}
			targets, err := h.targets(s, v.key, rows)
			if why := (*ViewError)(nil); errors.As(err, &why) {
				return impossible(why.reason)
			}
			if err != nil {
				return err
			}
			for _, target := range targets {
				changed, err := v.change(h, s, target)
				if err != nil {
					return impossible(err)
				}
				switch {
				case changed == nil:
				case h.remove:
					err = rows.Delete(target.key)
				default:
					err = rows.Put(*changed)
				}
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// target is a row that a handler may change.
type target struct {
	key    string
	stored *record           // nil if there is none yet
	named  map[string]string // raw JSON of the fields that make a new row
}

// targets finds the rows that a handler names. A missing value equals nothing,
// so it names none.
func (h *handler) targets(s *scope, key []string, rows Rows) ([]target, error) {
	texts := make(map[string]string, len(h.rows))
	raw := make(map[string]string, len(h.rows))
	for i := range h.rows {
		a := &h.rows[i]
		read, err := a.value.present(s)
		if why := (*absent)(nil); errors.As(err, &why) {
			return nil, nil
		}
		var text string
		if err == nil {
			text, err = textOf(read)
		}
		if err == nil {
			var written strings.Builder
			err = write(&written, read, s.work, 0)
			raw[a.field] = written.String()
		}
		if err != nil {
			return nil, &ViewError{fmt.Errorf("rows: field %q: %w", a.field, err)}
		}
		texts[a.field] = text
	}
	if h.whole {
		values := make([]string, len(key))
		for i, field := range key {
			values[i] = texts[field]
		}
		named, err := json.Marshal(values)
		if err != nil {
			return nil, err
		}
		stored, err := rows.Get(string(named))
		if err != nil || (stored == nil && h.remove) {
			return nil, err
		}
		found := target{key: string(named), named: raw}
		if stored != nil {
			found.stored = &record{raw: stored.Data}
		}
		return []target{found}, nil
	}
	fields := make(map[string][]string, len(texts))
	for field, text := range texts {
		fields[field] = RowTexts(text)
	}
	matched, err := rows.Match(fields)
	targets := make([]target, len(matched))
	for i, row := range matched {
		targets[i] = target{key: row.Key, stored: &record{raw: row.Data}}
	}
	return targets, err
}

// change works out a row, or returns nil to leave it alone.
func (v *View) change(h *handler, event *scope, t target) (*Row, error) {
	// Each row has its own steps, because they can depend on it.
	s := *event
	s.work = &work{functions: event.work.functions, created: event.work.created}
	s.found = maps.Clone(event.found)
	s.found[rowName] = t.stored
	s.steps = make(map[string]step, len(h.let))
	if h.when != nil {
		applies, err := h.when.holds(&s)
		if err != nil {
			return nil, fmt.Errorf("when: %w", err)
		}
		if !applies {
			return nil, nil
		}
	}
	if h.remove {
		return &Row{Key: t.key}, nil
	}
	fields := maps.Clone(t.named)
	if t.stored != nil {
		if _, err := t.stored.field(""); err != nil {
			return nil, err
		}
		fields = maps.Clone(t.stored.members)
	}
	if err := assign(fields, h.record[0].fields, &s); err != nil {
		return nil, fmt.Errorf("set: %w", err)
	}
	if len(v.derive) > 0 {
		for i := range v.derive {
			delete(fields, v.derive[i].field)
		}
		changed := &record{raw: writeMembers(fields), members: maps.Clone(fields)}
		s := scope{work: s.work, rule: v.derived, found: map[string]*record{rowName: changed}}
		if err := assign(fields, v.derive, &s); err != nil {
			return nil, fmt.Errorf("derive: %w", err)
		}
	}
	order := make(map[string]string, len(fields))
	for field, raw := range fields {
		if text, single := rowText(raw); single {
			order[field] = text
		}
	}
	encoded, err := json.Marshal(order)
	return &Row{Key: t.key, Data: writeMembers(fields), Order: string(encoded)}, err
}

func assign(fields map[string]string, assignments []assignment, s *scope) error {
	for i := range assignments {
		a := &assignments[i]
		v, err := a.value.value(s)
		var written strings.Builder
		if err == nil && v != nil {
			err = write(&written, v, s.work, 0)
		}
		if err != nil {
			return &fieldError{a.field, err}
		}
		if v == nil {
			delete(fields, a.field)
		} else {
			fields[a.field] = written.String()
		}
	}
	return nil
}

func writeMembers(fields map[string]string) string {
	var out strings.Builder
	out.WriteByte('{')
	for i, name := range slices.Sorted(maps.Keys(fields)) {
		if i > 0 {
			out.WriteByte(',')
		}
		_ = writeName(&out, name) // a name that was read can be written
		out.WriteString(fields[name])
	}
	out.WriteByte('}')
	return out.String()
}
