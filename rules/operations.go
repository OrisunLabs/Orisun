package rules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/goccy/go-json"
)

const (
	opRound = "$round"

	// maxJoined is the most bytes of text that $join makes.
	maxJoined = 1 << 16
)

// operations are the operators that need no more than the values of their
// operands.
var operations = map[string]*operation{
	"$add":      arithmetic(add),
	"$subtract": arithmetic(subtract),
	"$multiply": arithmetic(multiply),
	"$divide":   arithmetic(divide),
	"$min":      pick(func(order int) bool { return order <= 0 }),
	"$max":      pick(func(order int) bool { return order >= 0 }),

	"$less_than": comparison(func(order int) bool { return order < 0 }),
	"$at_most":   comparison(func(order int) bool { return order <= 0 }),

	"$date": {needs: []kind{kindNumber, kindNumber, kindNumber}, gives: kindDate, apply: func(_ *work, operands []any) (value, error) {
		var parts [3]int
		for i := range parts {
			var err error
			if parts[i], err = operands[i].(*number).whole(9999); err != nil {
				return nil, err
			}
		}
		return dateValue(newDay(parts[0], parts[1], parts[2]))
	}},
	"$date_in": {needs: []kind{kindMoment, kindSingle}, gives: kindDate, apply: func(_ *work, operands []any) (value, error) {
		zone, err := timeZone(operands[1].(string))
		if err != nil {
			return nil, err
		}
		return dateValue(dateIn(operands[0].(ordered).at, zone))
	}},
	"$year":  datePart(func(d day) int { return d.Year() }),
	"$month": datePart(func(d day) int { return int(d.Month()) }),
	"$day":   datePart(day.Day),
	"$add_days": moveDate(func(d day, days int) (day, error) {
		return d.addDays(days)
	}),
	"$add_months": moveDate(func(d day, months int) (day, error) {
		return d.addMonths(months)
	}),
	"$days_between": {needs: []kind{kindDate, kindDate}, gives: kindNumber, apply: func(_ *work, operands []any) (value, error) {
		return whole(daysBetween(operands[0].(day), operands[1].(day))), nil
	}},

	"$range": {needs: []kind{kindNumber, kindNumber}, gives: kindList, apply: func(work *work, operands []any) (value, error) {
		const limit = 1 << 40
		first, err := operands[0].(*number).whole(limit)
		if err != nil {
			return nil, err
		}
		last, err := operands[1].(*number).whole(limit)
		if err != nil {
			return nil, err
		}
		if last < first {
			return []value{}, nil
		}
		if err := work.spend(last - first + 1); err != nil {
			return nil, err
		}
		list := make([]value, last-first+1)
		for i := range list {
			list[i] = whole(int64(first + i))
		}
		return list, nil
	}},
	"$append": {needs: []kind{kindList, kindAny}, gives: kindList, apply: func(work *work, operands []any) (value, error) {
		list := operands[0].([]value)
		return append(slices.Clip(list), operands[1]), work.spend(1 + len(list)/32)
	}},
	"$set": {needs: []kind{kindObject, kindSingle, kindAny}, gives: kindObject, apply: func(work *work, operands []any) (value, error) {
		changed := maps.Clone(operands[0].(object))
		changed[operands[1].(string)] = operands[2]
		return changed, work.spend(len(changed))
	}},
	"$merge": {needs: []kind{kindObject, kindObject}, gives: kindObject, apply: func(work *work, operands []any) (value, error) {
		merged := maps.Clone(operands[0].(object))
		maps.Copy(merged, operands[1].(object))
		return merged, work.spend(len(merged))
	}},
	"$entries": {needs: []kind{kindObject}, gives: kindList, apply: func(work *work, operands []any) (value, error) {
		fields := operands[0].(object)
		entries := make([]value, 0, len(fields))
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			encoded, err := json.Marshal(name)
			if err != nil {
				return nil, err
			}
			entries = append(entries, object{"name": scalar(encoded), "value": fields[name]})
		}
		return entries, work.spend(len(fields))
	}},

	"$join": {needs: []kind{kindList, kindSingle}, gives: kindOrdered | kindText, apply: func(work *work, operands []any) (value, error) {
		list, separator := operands[0].([]value), operands[1].(string)
		if err := work.spend(len(list)); err != nil {
			return nil, err
		}
		var joined strings.Builder
		for i, item := range list {
			text, err := textOf(item)
			if err != nil {
				return nil, fmt.Errorf("item %d: %w", i+1, err)
			}
			if i > 0 {
				joined.WriteString(separator)
			}
			if joined.WriteString(text); joined.Len() > maxJoined {
				return nil, fmt.Errorf("the text would have more than %d bytes", maxJoined)
			}
		}
		encoded, err := json.Marshal(joined.String())
		if err != nil {
			return nil, err
		}
		return scalar(encoded), work.spend(joined.Len() / 32)
	}},
}

// roundings are the operations behind $round, whose last operand is fixed.
var roundings = map[string]*operation{
	roundHalfUp: rounding(roundHalfUp), roundHalfEven: rounding(roundHalfEven), roundDown: rounding(roundDown), roundUp: rounding(roundUp),
}

func arithmetic(calculate func(a, b *number) (*number, error)) *operation {
	return &operation{needs: []kind{kindNumber, kindNumber}, gives: kindNumber, apply: func(_ *work, operands []any) (value, error) {
		return numberValue(calculate(operands[0].(*number), operands[1].(*number)))
	}}
}

func rounding(how string) *operation {
	return &operation{needs: []kind{kindNumber, kindNumber}, gives: kindNumber, apply: func(_ *work, operands []any) (value, error) {
		places, err := operands[1].(*number).whole(maxDigits)
		if err == nil && places < 0 {
			err = errors.New("the number of decimal places cannot be negative")
		}
		if err != nil {
			return nil, err
		}
		return numberValue(round(operands[0].(*number), places, how))
	}}
}

func comparison(holds func(order int) bool) *operation {
	return &operation{needs: []kind{kindOrdered, kindOrdered}, gives: kindCondition, apply: func(_ *work, operands []any) (value, error) {
		order, err := operands[0].(ordered).compare(operands[1].(ordered))
		if err != nil {
			return nil, err
		}
		return condition(holds(order)), nil
	}}
}

// pick returns the first operand if its order suits, and else the second.
func pick(first func(order int) bool) *operation {
	return &operation{needs: []kind{kindOrdered, kindOrdered}, gives: kindOrdered, apply: func(_ *work, operands []any) (value, error) {
		a, b := operands[0].(ordered), operands[1].(ordered)
		order, err := a.compare(b)
		if err != nil {
			return nil, err
		}
		chosen := b
		if first(order) {
			chosen = a
		}
		switch chosen.kind {
		case kindNumber:
			return &number{value: chosen.number.value, places: chosen.number.places, text: a.number.text || b.number.text}, nil
		case kindDate:
			return day{chosen.at}, nil
		}
		return chosen.source, nil
	}}
}

func datePart(part func(day) int) *operation {
	return &operation{needs: []kind{kindDate}, gives: kindNumber, apply: func(_ *work, operands []any) (value, error) {
		return whole(int64(part(operands[0].(day)))), nil
	}}
}

func moveDate(move func(day, int) (day, error)) *operation {
	return &operation{needs: []kind{kindDate, kindNumber}, gives: kindDate, apply: func(_ *work, operands []any) (value, error) {
		count, err := operands[1].(*number).whole(maxDays)
		if err != nil {
			return nil, err
		}
		return dateValue(move(operands[0].(day), count))
	}}
}

// These keep a nil pointer or a zero date from becoming a value.
func numberValue(n *number, err error) (value, error) {
	if err != nil {
		return nil, err
	}
	return n, nil
}

func dateValue(d day, err error) (value, error) {
	if err != nil {
		return nil, err
	}
	return d, nil
}

// Operands returns how many values an operator such as "$add" takes, so that
// tools which write expressions know the same operators as this package. It is 0
// for operators that are written in a form of their own. An operator of one value
// takes it directly, and others take a list.
func Operands(operator string) (count int, known bool) {
	switch operator {
	case reference, opLet, opFold, opCall, opNewID, opSum, opRound, opAny, opAll:
		return 0, true
	case opNot, opQuote, opUnquote:
		return 1, true
	case opDefault, opEqual, opGet:
		return 2, true
	case opIf:
		return 3, true
	}
	if strict := operations[operator]; strict != nil {
		return len(strict.needs), true
	}
	return 0, false
}
