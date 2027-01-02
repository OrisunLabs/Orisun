package views

import (
	"strconv"
	"strings"
)

// SQL writes the statements that read the rows of a build. Databases differ only
// in how they spell a field and an argument. The table has the columns key and
// data, and compares text by its bytes.
type SQL struct {
	Table string
	// Field is the text that stands for a field in rules.Row.Order, or an empty
	// one. Indexes must spell it in the same way.
	Field func(field string) string
	// Raw is the JSON of a field as text, or an empty text.
	Raw func(field string) string
	// Argument refers to an argument, counted from 1.
	Argument func(n int) string
}

// Match selects the key and data of the rows that rules.Rows.Match asks for.
func (s SQL) Match(fields map[string][]string) (string, []any) {
	var conditions []Condition
	for field, texts := range fields {
		conditions = append(conditions, Condition{Field: field, Texts: texts})
	}
	var args []any
	return "SELECT key, data FROM " + s.Table + " WHERE " + s.filter(Filter{conditions}, &args) + " ORDER BY key", args
}

// add appends an argument and refers to it.
func (s SQL) add(args *[]any, text string) string {
	*args = append(*args, text)
	return s.Argument(len(*args))
}

// filter renders a filter and appends its arguments.
func (s SQL) filter(filter Filter, args *[]any) string {
	if len(filter) == 0 {
		return "true"
	}
	alternatives := make([]string, len(filter))
	for i, conditions := range filter {
		parts := make([]string, len(conditions))
		for j, c := range conditions {
			parts[j] = s.condition(c, args)
		}
		alternatives[i] = "(" + strings.Join(parts, " AND ") + ")"
	}
	return "(" + strings.Join(alternatives, " OR ") + ")"
}

func (s SQL) condition(c Condition, args *[]any) string {
	field := s.Field(c.Field)
	if len(c.Texts) > 0 {
		named := make([]string, len(c.Texts))
		for i, text := range c.Texts {
			named[i] = s.add(args, text)
		}
		places := strings.Join(named, ", ")
		if c.Not {
			return "(" + field + " <> '' AND " + field + " NOT IN (" + places + "))"
		}
		return field + " IN (" + places + ")"
	}
	ranges := make([]string, len(c.Ranges))
	for i, r := range c.Ranges {
		from, to := ">=", "<="
		if r.AfterFrom {
			from = ">"
		}
		if r.BeforeTo {
			to = "<"
		}
		ranges[i] = "(" + field + " " + from + " " + s.add(args, r.From) + " AND " + field + " " + to + " " + s.add(args, r.To) + ")"
	}
	return "(" + strings.Join(ranges, " OR ") + ")"
}

// Page returns the data of each row, and then its place as in Plan.After.
func (s SQL) Page(plan Plan) (string, []any) {
	var args []any
	where := s.filter(plan.Where, &args)
	terms := make([]string, 0, len(plan.Order)+1)
	descending := make([]bool, 0, len(plan.Order)+1)
	for _, order := range plan.Order {
		terms, descending = append(terms, s.Field(order.Field)), append(descending, order.Descending)
	}
	// The key turns around with the order, so that a page can be read backwards.
	terms, descending = append(terms, "key"), append(descending, len(descending) > 0 && descending[len(descending)-1])
	if plan.After != nil {
		where += " AND " + s.afterRow(terms, descending, plan.After, &args)
	}
	ordered := make([]string, len(terms))
	for i, term := range terms {
		ordered[i] = term
		if descending[i] {
			ordered[i] += " DESC"
		}
	}
	statement := "SELECT data, " + strings.Join(terms, ", ") + " FROM " + s.Table + " WHERE " + where + " ORDER BY " + strings.Join(ordered, ", ")
	if plan.Limit > 0 {
		statement += " LIMIT " + strconv.FormatUint(uint64(plan.Limit), 10)
	}
	return statement, args
}

// afterRow selects what follows a row. The condition on the first term alone
// is redundant, but lets an index find the place.
func (s SQL) afterRow(terms []string, descending []bool, after []string, args *[]any) string {
	operator := func(i int) string {
		if descending[i] {
			return " <"
		}
		return " >"
	}
	condition := terms[0] + operator(0) + "= " + s.add(args, after[0]) + " AND ("
	for i := range terms {
		if i > 0 {
			condition += " OR "
		}
		condition += "("
		for j := range i {
			condition += terms[j] + " = " + s.add(args, after[j]) + " AND "
		}
		condition += terms[i] + operator(i) + " " + s.add(args, after[i]) + ")"
	}
	return condition + ")"
}

// Total returns By, Value, and Count of each Group.
func (s SQL) Total(where Filter, total TotalPlan) (string, []any) {
	var args []any
	condition := s.filter(where, &args) + " AND " + s.filter(total.Where, &args)
	raw := func(field string) string {
		if field == "" {
			return "''"
		}
		return s.Raw(field)
	}
	statement := "SELECT " + raw(total.By) + " AS by_value, " + raw(total.Sum) + " AS sum_value, count(*) FROM " + s.Table + " WHERE " + condition + " GROUP BY by_value, sum_value"
	if total.By != "" {
		// Grouping by this as well changes no group, but standard SQL requires it.
		statement += ", " + s.Field(total.By) + " ORDER BY " + s.Field(total.By) + ", by_value, sum_value"
	}
	return statement, args
}
