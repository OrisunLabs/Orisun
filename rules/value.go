package rules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// value is what an expression stands for. Values never change. Nil is a missing
// value; JSON null is missing too, as it is in queries. The others are:
//
//	scalar             raw JSON: text, a number, true, or false
//	*number            calculated, or written as a number in a definition
//	day                calculated
//	[]value, object    built by a rule
//	*record, *array    read from an event, and kept as written
type value any

type scalar string

const (
	yes = scalar("true")
	no  = scalar("false")
)

func condition(holds bool) value {
	if holds {
		return yes
	}
	return no
}

type object map[string]value

// array is a JSON list, read when first needed.
type array struct {
	raw   string
	items []value
	read  bool
}

// readValue wraps raw JSON.
func readValue(raw string) value {
	switch raw[0] {
	case 'n':
		return nil
	case '{':
		return &record{raw: raw}
	case '[':
		return &array{raw: raw}
	}
	return scalar(raw)
}

func (a *array) values() ([]value, error) {
	if !a.read {
		var items []json.RawMessage
		if err := json.Unmarshal([]byte(a.raw), &items); err != nil {
			return nil, err
		}
		a.items = make([]value, len(items))
		for i, item := range items {
			a.items[i] = readValue(strings.TrimSpace(string(item)))
		}
		a.read = true
	}
	return a.items, nil
}

// record is a JSON object, such as an event or an item of a list.
type record struct {
	eventType string // empty unless it is an event
	position  orisun.Position
	pending   bool              // part of the save being judged, with no position yet
	raw       string            // empty if members were left out
	members   map[string]string // raw JSON by field; "" marks a repeated field
	nested    map[string]value  // lists and objects that were read before
}

// newRecord reads an event.
func newRecord(eventType, dateCreated, data string) (*record, error) {
	encoded, err := json.Marshal(eventType)
	if err != nil {
		return nil, err
	}
	r := &record{eventType: eventType, raw: data, members: map[string]string{eventTypeKey: string(encoded), dateCreatedKey: `"` + dateCreated + `"`}}
	return r, r.addMembers(data)
}

func (r *record) addMembers(data string) error {
	return eventdata.VisitRootMembers(data, func(key, value string) bool {
		if _, repeated := r.members[key]; repeated {
			value = ""
		}
		r.members[key] = value
		return true
	})
}

// field returns nil for a missing field.
func (r *record) field(name string) (value, error) {
	if r.members == nil {
		r.members = make(map[string]string)
		if err := r.addMembers(r.raw); err != nil {
			return nil, err
		}
	}
	raw, ok := r.members[name]
	switch {
	case !ok:
		return nil, nil
	case raw == "":
		return nil, fmt.Errorf("field %q is repeated", name)
	case raw[0] != '{' && raw[0] != '[':
		return readValue(raw), nil
	}
	if read, ok := r.nested[name]; ok {
		return read, nil
	}
	if r.nested == nil {
		r.nested = make(map[string]value)
	}
	r.nested[name] = readValue(raw)
	return r.nested[name], nil
}

// fields copies what the application wrote, without the envelope.
func (r *record) fields() (object, error) {
	if _, err := r.field(""); err != nil {
		return nil, err
	}
	fields := make(object, len(r.members))
	for name := range r.members {
		if r.eventType != "" && eventdata.IsReservedKey(name) {
			continue
		}
		read, err := r.field(name)
		if err != nil {
			return nil, err
		}
		fields[name] = read
	}
	return fields, nil
}

// objects returns the items of a list of objects.
func (r *record) objects(list string) ([]*record, error) {
	read, err := r.field(list)
	if err != nil {
		return nil, err
	}
	items, err := listOf(read)
	if err != nil {
		return nil, fmt.Errorf("field %q must be a list of objects", list)
	}
	records := make([]*record, len(items))
	for i, item := range items {
		var ok bool
		if records[i], ok = item.(*record); !ok {
			return nil, fmt.Errorf("field %q must be a list of objects", list)
		}
	}
	return records, nil
}

// follow reads a path. Names can contain dots themselves, so the longest name
// that exists is taken first. If there is none, the path can still be an object
// whose fields are spelled out. A step into something that has no fields is
// missing, as it is in queries.
func follow(from value, path []string) (value, error) {
	if missing, ok := from.(*record); ok && missing == nil {
		return nil, nil
	}
	for len(path) > 0 {
		taken := len(path)
		for ; taken > 0; taken-- {
			field, exists, err := fieldOf(from, joined(path[:taken]))
			if err != nil {
				return nil, err
			}
			if exists {
				from = field
				break
			}
		}
		if taken == 0 {
			return spelled(from, joined(path)+".")
		}
		path = path[taken:]
	}
	return from, nil
}

// spelled reads an object that is stored without one: {"fee.code": "a"} has the
// field "code" of an object "fee". It returns nil if no name has the prefix.
func spelled(from value, prefix string) (value, error) {
	var names []string
	collect := func(name string) {
		if len(name) > len(prefix) && strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}
	switch holder := from.(type) {
	case *record:
		for name := range holder.members {
			collect(name)
		}
	case object:
		for name := range holder {
			collect(name)
		}
	}
	if len(names) == 0 {
		return nil, nil
	}
	slices.Sort(names) // a field comes before those that are spelled as its own
	whole := make(object)
	for _, name := range names {
		field, _, err := fieldOf(from, name)
		if err != nil {
			return nil, err
		}
		at, rest := whole, name[len(prefix):]
		for {
			first, more, dotted := strings.Cut(rest, ".")
			if !dotted || first == "" || more == "" {
				break
			}
			_, exact, err := fieldOf(from, name[:len(name)-len(more)-1])
			if err != nil {
				return nil, err
			}
			if exact {
				break // the name is taken, and so this one stays as it is
			}
			inner, _ := at[first].(object)
			if inner == nil {
				inner = make(object)
				at[first] = inner
			}
			at, rest = inner, more
		}
		at[rest] = field
	}
	return whole, nil
}

func joined(path []string) string {
	if len(path) == 1 {
		return path[0]
	}
	return strings.Join(path, ".")
}

func fieldOf(from value, name string) (field value, exists bool, err error) {
	switch holder := from.(type) {
	case *record:
		if field, err = holder.field(name); err == nil {
			_, exists = holder.members[name]
		}
	case object:
		field, exists = holder[name]
	}
	return field, exists, err
}

func listOf(v value) ([]value, error) {
	switch list := v.(type) {
	case []value:
		return list, nil
	case *array:
		return list.values()
	}
	return nil, errors.New("must be a list")
}

func objectOf(v value) (object, error) {
	switch fields := v.(type) {
	case object:
		return fields, nil
	case *record:
		return fields.fields()
	}
	return nil, errors.New("must be an object")
}

func numberOf(v value) (*number, error) {
	switch n := v.(type) {
	case *number:
		return n, nil
	case scalar:
		return parseNumber(string(n))
	}
	return nil, errors.New("must be a number")
}

func conditionOf(v value) (bool, error) {
	if v != yes && v != no {
		return false, errors.New("must be true or false")
	}
	return v == yes, nil
}

// textOf renders a single value as the text that content queries compare.
func textOf(v value) (string, error) {
	switch single := v.(type) {
	case scalar:
		return scalarText(string(single))
	case *number:
		return single.digits()
	case day:
		return single.text(), nil
	}
	return "", errors.New("must be a string, boolean, or integer")
}

func dateOf(v value) (day, error) {
	if date, ok := v.(day); ok {
		return date, nil
	}
	text, err := textOf(v)
	if err != nil {
		return day{}, err
	}
	return parseDate(text)
}

func momentOf(v value) (time.Time, error) {
	text, err := textOf(v)
	if err != nil {
		return time.Time{}, err
	}
	return parseMoment(text)
}

// ordered is a value that can come before another one.
type ordered struct {
	kind   kind // kindNumber, kindDate, or kindMoment
	number *number
	at     time.Time
	source value
}

func orderedOf(v value) (ordered, error) {
	if date, ok := v.(day); ok {
		return ordered{kind: kindDate, at: date.Time, source: v}, nil
	}
	if raw, ok := v.(scalar); ok && raw[0] == '"' {
		switch text := string(raw[1 : len(raw)-1]); {
		case isDate(text):
			date, err := parseDate(text)
			return ordered{kind: kindDate, at: date.Time, source: v}, err
		case isMoment(text):
			at, err := parseMoment(text)
			return ordered{kind: kindMoment, at: at, source: v}, err
		}
	}
	n, err := numberOf(v)
	return ordered{kind: kindNumber, number: n, source: v}, err
}

func (a ordered) compare(b ordered) (int, error) {
	switch {
	case a.kind != b.kind:
		return 0, fmt.Errorf("cannot compare %s with %s", a.kind, b.kind)
	case a.kind == kindNumber:
		return a.number.value.Cmp(b.number.value), nil
	}
	return a.at.Compare(b.at), nil
}

// equal compares as queries do, by text, unless a side is a *number: 12.50 is
// then equal to 12.5. A missing value equals nothing.
func equal(a, b value) (bool, error) {
	if a == nil || b == nil {
		return false, nil
	}
	_, amountA := a.(*number)
	_, amountB := b.(*number)
	if amountA || amountB {
		first, errA := numberOf(a)
		second, errB := numberOf(b)
		if errA == nil && errB == nil {
			return first.value.Cmp(second.value) == 0, nil
		}
	}
	first, err := textOf(a)
	if err != nil {
		return false, err
	}
	second, err := textOf(b)
	return err == nil && first == second, err
}

// maxResultDepth keeps the values that rules build within what databases read.
const maxResultDepth = 200

// write appends a value as JSON. Fields are sorted, so that the same decision
// always gives the same text.
func write(out *strings.Builder, v value, work *work, depth int) error {
	if depth > maxResultDepth {
		return fmt.Errorf("the result nests deeper than %d levels", maxResultDepth)
	}
	copied := func(raw string) error {
		out.WriteString(raw)
		return work.spend(1 + len(raw)/64)
	}
	switch v := v.(type) {
	case nil:
		return copied("null") // a null that an event contains
	case scalar:
		return copied(string(v))
	case *record:
		if v.raw == "" {
			return errors.New("the whole event is not available")
		}
		return copied(strings.TrimSpace(v.raw))
	case *array:
		return copied(v.raw)
	case day:
		return copied(`"` + v.text() + `"`)
	case *number:
		text, err := v.json()
		if err != nil {
			return err
		}
		return copied(text)
	case []value:
		out.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				out.WriteByte(',')
			}
			if err := write(out, item, work, depth+1); err != nil {
				return err
			}
		}
		out.WriteByte(']')
		return work.spend(1)
	case object:
		out.WriteByte('{')
		for i, name := range slices.Sorted(maps.Keys(v)) {
			if i > 0 {
				out.WriteByte(',')
			}
			if err := writeName(out, name); err != nil {
				return err
			}
			if err := write(out, v[name], work, depth+1); err != nil {
				return err
			}
		}
		out.WriteByte('}')
		return work.spend(1)
	}
	return fmt.Errorf("cannot write %T", v)
}

func writeName(out *strings.Builder, name string) error {
	encoded, err := json.Marshal(name)
	if err == nil {
		out.Write(encoded)
		out.WriteByte(':')
	}
	return err
}
