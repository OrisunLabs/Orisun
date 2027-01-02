package rules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/google/uuid"
)

// Type is the data of a $TypeDefined event: which fields events of one type
// have, and what must be true of them. It applies to what callers save and to
// what rules record. It is immutable and safe for concurrent use.
type Type struct {
	name    string
	is      *form // an object
	require []requirement
}

// form says what a value looks like.
type form struct {
	is       string
	optional bool // the field can be missing

	// For numbers, limits of the value; for text, lists, and maps, of its length.
	atLeast, atMost *number
	trimmed         bool             // text has no space around it
	places          *int             // the most decimal places
	version         int              // of a uuid, or 0 for any
	options         []string         // of a formOneOf
	item            *form            // of a list or map
	fields          map[string]*form // of an object
}

const (
	formText    = "text"
	formWhole   = "whole"   // a JSON number
	formDecimal = "decimal" // a number in text
	formBoolean = "true_or_false"
	formDate    = "date"
	formMoment  = "moment"
	formUUID    = "uuid"

	// These are keys of their own, whose value says more.
	formOneOf  = "one_of"
	formList   = "list_of"
	formMap    = "map_of"
	formObject = "fields"
)

// formDetails lists what can be said about each form besides what it is.
var formDetails = map[string][]string{
	formText:    {"at_least", "at_most", "trimmed"},
	formWhole:   {"at_least", "at_most"},
	formDecimal: {"at_least", "at_most", "places"},
	formBoolean: nil,
	formDate:    nil,
	formMoment:  nil,
	formUUID:    {"version"},
	formOneOf:   nil,
	formList:    {"at_least", "at_most"},
	formMap:     {"at_least", "at_most"},
	formObject:  nil,
}

// ParseType reads the data of a $TypeDefined event.
func ParseType(data string) (*Type, error) {
	if !json.Valid([]byte(data)) {
		return nil, errors.New("type is not valid JSON")
	}
	defined := &Type{}
	err := visitObject(data, func(key, value string) (err error) {
		switch key {
		case "type":
			if defined.name, err = parseName(value); err == nil && strings.HasPrefix(defined.name, "$") {
				err = errors.New("types that start with $ belong to Orisun")
			}
		case formObject:
			defined.is = &form{is: formObject}
			defined.is.fields, err = parseFields(value, 0)
			for _, name := range slices.Sorted(maps.Keys(defined.is.fields)) {
				if err == nil {
					err = validateField(name)
				}
			}
		case "require":
			defined.require, err = parseRequire(value)
		default:
			return fmt.Errorf("unknown field %q", key)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		return nil
	})
	if err == nil && (defined.name == "" || defined.is == nil) {
		err = errors.New("type and fields are required")
	}
	if err == nil {
		err = defined.visitExpressions(func(e *expression) error {
			if e.source != "" && !e.local && e.source != requestName {
				return fmt.Errorf("unknown name %q; a type sees only %q", e.source, requestName)
			}
			return nil
		})
	}
	if err == nil {
		err = (&shapes{event: defined.shape()}).checkType(defined)
	}
	if err != nil {
		return nil, fmt.Errorf("invalid type: %w", err)
	}
	return defined, nil
}

func (t *Type) visitExpressions(visit func(*expression) error) error {
	for i := range t.require {
		if err := t.require[i].condition.visit(visit); err != nil {
			return fmt.Errorf("require: %q: %w", t.require[i].name, err)
		}
	}
	return nil
}

func parseFields(raw string, depth int) (map[string]*form, error) {
	fields := make(map[string]*form)
	err := visitObject(raw, func(name, value string) error {
		if name == "" {
			return errors.New("every field needs a name")
		}
		if strings.HasPrefix(name, orisun.SystemPrefix) {
			return fmt.Errorf("field %q: %w", name, errSystemName)
		}
		field, err := parseForm(value, depth+1, true)
		if err != nil {
			return fmt.Errorf("field %q: %w", name, err)
		}
		fields[name] = field
		return nil
	})
	return fields, err
}

func parseForm(raw string, depth int, isField bool) (*form, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("fields cannot nest deeper than %d levels", maxDepth)
	}
	parsed := &form{}
	details := make(map[string]string)
	err := visitObject(raw, func(key, value string) (err error) {
		switch key {
		case "is", formOneOf, formList, formMap, formObject:
			if parsed.is != "" {
				return errors.New("must say one thing that it is")
			}
			parsed.is = key
		}
		switch key {
		case "is":
			if parsed.is, err = parseName(value); err == nil {
				if _, known := formDetails[parsed.is]; !known || slices.Contains([]string{formOneOf, formList, formMap, formObject}, parsed.is) {
					err = fmt.Errorf("unknown form %q", parsed.is)
				}
			}
		case formOneOf:
			parsed.options, err = parseNames(value)
		case formList, formMap:
			parsed.item, err = parseForm(value, depth+1, false)
		case formObject:
			parsed.fields, err = parseFields(value, depth)
		case "optional":
			if !isField {
				return errors.New("only a field can be optional")
			}
			parsed.optional, err = parseTrue(value)
		default:
			details[key] = value
		}
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		return nil
	})
	if err == nil && parsed.is == "" {
		err = errors.New(`must say what it is, such as {"is": "text"}`)
	}
	for _, key := range slices.Sorted(maps.Keys(details)) {
		if err != nil {
			break
		}
		if !slices.Contains(formDetails[parsed.is], key) {
			return nil, fmt.Errorf("unknown detail %q of %s", key, parsed.is)
		}
		if err = parsed.parseDetail(key, details[key]); err != nil {
			err = fmt.Errorf("%s: %w", key, err)
		}
	}
	if err == nil && parsed.atLeast != nil && parsed.atMost != nil && parsed.atLeast.value.Cmp(parsed.atMost.value) > 0 {
		err = errors.New("at_least is more than at_most")
	}
	return parsed, err
}

func (f *form) parseDetail(key, raw string) (err error) {
	switch key {
	case "trimmed":
		f.trimmed, err = parseTrue(raw)
	case "places":
		places, failed := strconv.Atoi(raw)
		if f.places = &places; failed != nil || places < 0 || places > maxDigits {
			err = fmt.Errorf("must be a whole number up to %d", maxDigits)
		}
	case "version":
		if f.version, err = strconv.Atoi(raw); err != nil || f.version < 1 || f.version > 8 {
			err = errors.New("must be from 1 to 8")
		}
	default: // at_least and at_most
		var limit *number
		if limit, err = parseNumber(raw); err == nil {
			switch {
			case f.is == formDecimal && !limit.text:
				err = errors.New(`must be a decimal in text, such as "0.00"`)
			case f.is != formDecimal && limit.text:
				err = errors.New("must be a JSON number")
			case f.is != formDecimal && f.is != formWhole && limit.value.Sign() < 0:
				err = errors.New("a length cannot be negative")
			}
		}
		if key == "at_least" {
			f.atLeast = limit
		} else {
			f.atMost = limit
		}
	}
	return err
}

// parseTrue reads a detail that is left out unless it is so.
func parseTrue(raw string) (bool, error) {
	if raw != "true" {
		return false, errors.New("must be true, or left out")
	}
	return true, nil
}

func (f *form) String() string {
	switch f.is {
	case formWhole:
		return "a whole JSON number"
	case formDecimal:
		return `a decimal in text, such as "12.50"`
	case formBoolean:
		return "true or false"
	case formDate:
		return "a date"
	case formMoment:
		return "a moment"
	case formUUID:
		return "a uuid"
	case formOneOf:
		quoted := make([]string, len(f.options))
		for i, option := range f.options {
			quoted[i] = strconv.Quote(option)
		}
		return strings.Join(quoted, " or ")
	case formList:
		return "a list"
	case formMap, formObject:
		return "an object"
	}
	return f.is
}

// fieldError says which field of an event is wrong.
type fieldError struct {
	field string
	err   error
}

func (e *fieldError) Error() string { return fmt.Sprintf("field %q: %v", e.field, e.err) }
func (e *fieldError) Unwrap() error { return e.err }

// check holds a value, as read from JSON, against its form.
func (f *form) check(v value) error {
	mustBe := func() error { return fmt.Errorf("must be %s", f) }
	switch f.is {
	case formList:
		items, err := listOf(v)
		if err != nil {
			return mustBe()
		}
		if err := f.checkLimits(whole(int64(len(items))), " items"); err != nil {
			return err
		}
		for i, item := range items {
			if err := f.item.checkPresent(item); err != nil {
				return fmt.Errorf("item %d: %w", i+1, err)
			}
		}
		return nil
	case formMap, formObject:
		holder, ok := v.(*record)
		if !ok || holder == nil {
			return mustBe()
		}
		return f.checkFields(holder)
	case formBoolean:
		if _, err := conditionOf(v); err != nil {
			return mustBe()
		}
		return nil
	case formWhole, formDecimal:
		n, err := numberOf(v)
		if err != nil || n.text != (f.is == formDecimal) {
			return mustBe()
		}
		if f.places != nil && n.places > *f.places {
			return fmt.Errorf("must have at most %d decimal places", *f.places)
		}
		return f.checkLimits(n, "")
	}
	if !isText(v) {
		return mustBe()
	}
	text, err := textOf(v)
	if err != nil {
		return err
	}
	switch f.is {
	case formText:
		if f.trimmed && strings.TrimSpace(text) != text {
			return errors.New("must not start or end with space")
		}
		return f.checkLimits(whole(int64(utf8.RuneCountInString(text))), " characters")
	case formOneOf:
		if !slices.Contains(f.options, text) {
			return mustBe()
		}
	case formDate:
		_, err = parseDate(text)
	case formMoment:
		// One spelling for each moment, because queries compare text.
		at, err := parseMoment(text)
		if err != nil || at.UTC().Format(time.RFC3339Nano) != text {
			return errors.New(`must be a moment in UTC without needless zeros, such as "2026-12-31T17:30:00Z"`)
		}
	case formUUID:
		id, err := uuid.Parse(text)
		if err != nil || id.String() != text || id == uuid.Nil || id.Variant() != uuid.RFC4122 {
			return errors.New("must be a uuid in lowercase")
		}
		if f.version != 0 && int(id.Version()) != f.version {
			return fmt.Errorf("must be a uuid of version %d", f.version)
		}
	}
	return err
}

func (f *form) checkPresent(v value) error {
	if v == nil {
		return errors.New("is missing")
	}
	return f.check(v)
}

func (f *form) checkLimits(n *number, unit string) error {
	for _, limit := range []struct {
		of    *number
		words string
		wrong int
	}{{f.atLeast, "at least", -1}, {f.atMost, "at most", 1}} {
		if limit.of != nil && n.value.Cmp(limit.of.value) == limit.wrong {
			digits, err := limit.of.digits()
			if err != nil {
				return err
			}
			if unit == "" {
				return fmt.Errorf("must be %s %s", limit.words, digits)
			}
			return fmt.Errorf("must have %s %s%s", limit.words, digits, unit)
		}
	}
	return nil
}

func (f *form) checkFields(holder *record) error {
	if _, err := holder.field(""); err != nil { // reads the members
		return err
	}
	names := make([]string, 0, len(holder.members))
	for name := range holder.members {
		if holder.eventType == "" || !eventdata.IsReservedKey(name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	if f.is == formMap {
		if err := f.checkLimits(whole(int64(len(names))), " fields"); err != nil {
			return err
		}
	}
	for _, name := range names {
		field := f.item
		if f.is == formObject {
			if field = f.fields[name]; field == nil {
				return &fieldError{name, errors.New("is not part of the type")}
			}
		}
		v, err := holder.field(name)
		if err == nil && (v != nil || !field.optional) {
			err = field.checkPresent(v)
		}
		if err != nil {
			return &fieldError{name, err}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(f.fields)) {
		if _, exists := holder.members[name]; !exists && !f.fields[name].optional {
			return &fieldError{name, errors.New("is missing")}
		}
	}
	return nil
}

var noRule = &Rule{}

// check holds an event against its type. A requirement is named if it is what
// fails.
func (t *Type) check(event *record, work *work) (requirement string, err error) {
	if err := t.is.checkFields(event); err != nil {
		return "", err
	}
	s := &scope{work: work, rule: noRule, request: event}
	for _, required := range t.require {
		held, err := required.condition.holds(s)
		if err != nil {
			return required.name, fmt.Errorf("%q cannot be checked: %w", required.name, err)
		}
		if !held {
			return required.name, fmt.Errorf("%q does not hold", required.name)
		}
	}
	return "", nil
}

// checkType refuses a request that does not have the form of its type. Unlike a
// broken rule, no change of state would make it acceptable.
func (s *Set) checkType(event *record, work *work) error {
	if s == nil || s.types[event.eventType] == nil {
		return nil
	}
	requirement, err := s.types[event.eventType].check(event, work)
	if err == nil {
		return nil
	}
	metadata := map[string]string{"event_type": event.eventType}
	if requirement != "" {
		metadata["requirement"] = requirement
	}
	var wrong *fieldError
	if errors.As(err, &wrong) {
		metadata["field"] = wrong.field
	}
	return statuscode.WithReason(statuscode.InvalidArgument, statuscode.ReasonTypeViolation, metadata,
		fmt.Sprintf("%s does not have the form of its type: %v", event.eventType, err))
}

// written gives numbers that are calculated, or part of a definition, the spelling
// that a type asks for: text for a decimal, and a JSON number for a whole one.
// Everything else is unchanged.
func (f *form) written(v value) value {
	if f == nil {
		return v
	}
	switch v := v.(type) {
	case *number:
		if text := f.is == formDecimal; v.text != text && (text || f.is == formWhole) {
			return &number{value: v.value, places: v.places, text: text}
		}
	case []value:
		if f.is == formList {
			items := make([]value, len(v))
			for i := range v {
				items[i] = f.item.written(v[i])
			}
			return items
		}
	case object:
		if f.is == formMap || f.is == formObject {
			fields := make(object, len(v))
			for name, field := range v {
				if f.is == formMap {
					fields[name] = f.item.written(field)
				} else {
					fields[name] = f.fields[name].written(field)
				}
			}
			return fields
		}
	}
	return v
}
