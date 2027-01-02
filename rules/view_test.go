package rules

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

const accountsView = `{"view":"accounts","key":["account"],"indexes":[["customer","openedOn"]],"derive":{"busy":{"$less_than":[1,{"$":"row.postings"}]}},"on":{
  "AccountOpened":{"find":{"customer":[{"__eventType":["CustomerRegistered","CustomerRenamed"],"customer":{"$":"event.customer"}}]},
    "rows":{"account":{"$":"event.account"}},"set":{"customer":{"$":"event.customer"},"customerName":{"$":"customer.name"},"postings":0}},
  "CustomerRenamed":{"rows":{"customer":{"$":"event.customer"}},"set":{"customerName":{"$":"event.name"}}},
  "AccountPosted":[{"rows":{"account":{"$":"event.account"}},"set":{"postings":{"$add":[{"$":"row.postings"},1]}}},
    {"rows":{"account":{"$":"event.account"}},"when":{"$equal":[{"$":"event.kind"},"fee"]},"set":{"note":{"$":"event.note"}}}],
  "AccountClosed":{"rows":{"account":{"$":"event.account"}},"remove":true}}}`

// memory is a log and the rows of one view.
type memory struct {
	t    *testing.T
	log  []FoundEvent
	rows map[string]Row
}

func (m *memory) Get(key string) (*Row, error) {
	if row, ok := m.rows[key]; ok {
		return &row, nil
	}
	return nil, nil
}

func (m *memory) Match(fields map[string][]string) ([]Row, error) {
	var matched []Row
	for _, row := range m.rows {
		order := &record{raw: row.Order}
		all := true
		for field, texts := range fields {
			v, err := order.field(field)
			require.NoError(m.t, err)
			text := ""
			if v != nil {
				text, err = textOf(v)
				require.NoError(m.t, err)
			}
			all = all && slices.Contains(texts, text)
		}
		if all {
			matched = append(matched, row)
		}
	}
	return matched, nil
}

func (m *memory) Put(row Row) error       { m.rows[row.Key] = row; return nil }
func (m *memory) Delete(key string) error { delete(m.rows, key); return nil }

func (m *memory) find(criteria []orisun.ReadCriterion) (*FoundEvent, error) {
	for _, event := range slices.Backward(m.log) {
		data := &record{raw: event.Data}
		for _, c := range criteria {
			if !slices.ContainsFunc(c.Tags, func(tag orisun.ReadTag) bool {
				if tag.Key == orisun.EventTypeKey {
					return tag.Value != event.EventType
				}
				v, err := data.field(tag.Key)
				if err != nil || v == nil {
					return true
				}
				text, err := textOf(v)
				return err != nil || text != tag.Value
			}) {
				return &event, nil
			}
		}
	}
	return nil, nil
}

func (m *memory) apply(view *View, eventType, data string) error {
	n := int64(len(m.log) + 1)
	event := FoundEvent{Position: orisun.Position{CommitPosition: n, PreparePosition: n}, EventType: eventType, Data: data, DateCreated: "2026-12-31T10:00:00Z"}
	err := view.Apply(event, m.find, m)
	m.log = append(m.log, event)
	return err
}

func newMemory(t *testing.T) *memory { return &memory{t: t, rows: make(map[string]Row)} }

func TestViewApplies(t *testing.T) {
	view, err := ParseView(accountsView)
	require.NoError(t, err)
	m := newMemory(t)
	row := func(account string) string { return m.rows[`["`+account+`"]`].Data }
	for _, event := range [][2]string{
		{"CustomerRegistered", `{"customer":"c","name":"Ada"}`},
		{"AccountOpened", `{"account":"a","customer":"c"}`},
		{"AccountOpened", `{"account":"b","customer":"nobody"}`},
		{"AccountPosted", `{"account":"a","kind":"fee","note":"first"}`},
		{"AccountPosted", `{"account":"a"}`},
	} {
		require.NoError(t, m.apply(view, event[0], event[1]))
	}
	require.JSONEq(t, `{"account":"a","customer":"c","customerName":"Ada","postings":2,"note":"first","busy":true}`, row("a"))
	require.JSONEq(t, `{"account":"b","customer":"nobody","postings":0,"busy":false}`, row("b"), "a lookup that finds nothing gives no field")

	require.NoError(t, m.apply(view, "CustomerRenamed", `{"customer":"c","name":"Grace"}`))
	require.NoError(t, m.apply(view, "AccountPosted", `{"account":"a","kind":"fee"}`))
	require.JSONEq(t, `{"account":"a","customer":"c","customerName":"Grace","postings":3,"busy":true}`, row("a"), "a value that is missing takes the field away")

	require.NoError(t, m.apply(view, "AccountClosed", `{"account":"a"}`))
	require.NoError(t, m.apply(view, "AccountClosed", `{"account":"a"}`), "there is nothing left to remove")
	require.Len(t, m.rows, 1)

	require.NoError(t, m.apply(view, "AccountOpened", `{"account":"d"}`))
	require.JSONEq(t, `{"account":"d","postings":0,"busy":false}`, row("d"), "a lookup without a value to look for finds nothing")
	require.NoError(t, m.apply(view, "AccountOpened", `{"customer":"c"}`))
	require.Len(t, m.rows, 2, "a key without a value names no row")

	err = m.apply(view, "AccountPosted", `{"account":"new"}`)
	var failure *ViewError
	require.ErrorAs(t, err, &failure, "the handler counts on a row")
	require.ErrorContains(t, err, "there is no row yet")
	require.ErrorContains(t, err, "position (12, 12)")
}

func TestViewRefusals(t *testing.T) {
	handler := func(h string) string { return `{"view":"v","key":["k"],"on":{"E":` + h + `}}` }
	for definition, reason := range map[string]string{
		`{"view":"v","key":["k"]}`:                                             "view, key, and on are required",
		handler(`{"set":{}}`):                                                  "rows is required",
		handler(`{"rows":{"k":1}}`):                                            "either set or remove is required",
		handler(`{"rows":{"k":1},"set":{},"remove":true}`):                     "either set or remove is required",
		handler(`{"rows":{"k":1},"set":{"k":2}}`):                              "part of the key",
		handler(`{"rows":{"other":1},"set":{}}`):                               `an index that starts with "other" is required`,
		handler(`{"rows":{"k":{"$":"row.x"}},"set":{}}`):                       `cannot depend on "row"`,
		handler(`{"let":{"a":{"$":"row.x"}},"rows":{"k":{"$":"a"}},"set":{}}`): `cannot depend on "row"`,
		handler(`{"find":{"f":[{"__eventType":"F","x":{"$":"row.x"}}]},"rows":{"k":{"$":"f.x"}},"set":{}}`): `cannot depend on "row"`,
		handler(`{"rows":{"k":1},"set":{"x":{"$new_id":"x"}}}`):                                             "",
		handler(`{"rows":{"k":1},"set":{"a\"b":1}}`):                                                        "cannot contain quotes",
		`{"view":"v","key":["k"],"derive":{"a":1,"b":{"$":"row.a"}},"on":{"E":{"rows":{"k":1},"set":{}}}}`:  "is derived, too",
		`{"view":"v","key":["k"],"derive":{"a":{"$":"event.x"}},"on":{"E":{"rows":{"k":1},"set":{}}}}`:      `only "row" has a meaning here`,
		`{"view":"v","key":["k"],"derive":{"a":1},"on":{"E":{"rows":{"k":1},"set":{"a":1}}}}`:               "is derived",
	} {
		_, err := ParseView(definition)
		require.Error(t, err, definition)
		require.ErrorContains(t, err, reason, definition)
	}
}

func TestViewIsCheckedWhenItIsDefined(t *testing.T) {
	change := func(eventType, data string) Change {
		c, err := ParseChange(eventType, data)
		require.NoError(t, err)
		return c
	}
	set := (*Set)(nil).With(change(orisun.FunctionDefinedEventType, `{"function":"double","of":["n"],"is":{"$multiply":[{"$":"n"},2]}}`))
	set = set.With(change(orisun.TypeDefinedEventType, `{"type":"E","fields":{"k":{"is":"text"},"n":{"is":"whole"}}}`))
	for value, reason := range map[string]string{
		`{"$call":["double",1]}`:             "",
		`{"$call":["treble",1]}`:             `calls function "treble", which is not defined`,
		`{"$call":["double",1,2]}`:           "with 2 values instead of 1",
		`{"$add":[{"$":"event.n"},1]}`:       "",
		`{"$add":[{"$":"event.k"},1]}`:       "does not fit the types",
		`{"$add":[{"$":"event.unknown"},1]}`: "does not fit the types",
		`{"$add":[{"$":"row.anything"},1]}`:  "",
	} {
		view := `{"view":"v","key":["k"],"on":{"E":{"rows":{"k":{"$":"event.k"}},"set":{"x":` + value + `}}}}`
		c := change(orisun.ViewDefinedEventType, view)
		_, err := set.Answer([]Request{{EventType: orisun.ViewDefinedEventType, Data: view, Change: &c}}, "2026-12-31T10:00:00Z",
			func([]orisun.ReadCriterion) (*FoundEvent, error) { return nil, nil })
		if reason == "" {
			require.NoError(t, err, value)
		} else {
			require.ErrorContains(t, err, reason, value)
		}
	}
}

// The text that stands for a value must put values in their own order.
func TestRowTextKeepsOrder(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	number := func() string {
		text := fmt.Sprintf("%d", r.Int64N(1_000_000)-500_000)
		if r.IntN(2) == 0 {
			text += fmt.Sprintf(".%d", r.IntN(1000))
		}
		if r.IntN(3) == 0 {
			text += fmt.Sprintf("e%d", r.IntN(40)-20)
		}
		return text
	}
	for range 200_000 {
		a, b := number(), number()
		want, ok := eventdata.CompareJSONNumbers(a, b)
		require.True(t, ok)
		ta, _ := rowText(a)
		tb, _ := rowText(b)
		if got := cmp.Compare(ta, tb); got != want {
			t.Fatalf("%s and %s compare %d, their texts %q and %q compare %d", a, b, want, ta, tb, got)
		}
	}
	for range 50_000 {
		moment := func() time.Time {
			return time.Date(2026, 12, 31, 10, 0, r.IntN(3), r.IntN(4)*[]int{1, 1000, 250_000_000}[r.IntN(3)], time.UTC)
		}
		a, b := moment(), moment()
		ta, _ := rowText(`"` + a.Format(time.RFC3339Nano) + `"`)
		tb, _ := rowText(`"` + b.Format(time.RFC3339Nano) + `"`)
		require.Equal(t, a.Compare(b), cmp.Compare(ta, tb))
		require.Equal(t, ta[:1], "t")
	}
}

func TestRowRangesAgreeWithValues(t *testing.T) {
	inside := func(ranges []RowRange, raw string) bool {
		text, _ := rowText(raw)
		return slices.ContainsFunc(ranges, func(r RowRange) bool {
			from, to := cmp.Compare(text, r.From), cmp.Compare(text, r.To)
			return (from > 0 || from == 0 && !r.AfterFrom) && (to < 0 || to == 0 && !r.BeforeTo)
		})
	}
	values := []string{"-12.5", "-3", "0", "0.5", "7", "10", "1e3"}
	for _, operator := range []string{"lt", "lte", "gt", "gte"} {
		for _, limit := range values {
			for _, v := range values {
				c, _ := eventdata.CompareJSONNumbers(v, limit)
				want := c < 0 && operator[0] == 'l' || c > 0 && operator[0] == 'g' || c == 0 && strings.HasSuffix(operator, "e")
				require.Equal(t, want, inside(RowRanges(operator, limit), v), "%s %s %s", v, operator, limit)
			}
		}
	}
	require.True(t, inside(RowRanges("gte", "2026-12-31"), `"2026-12-31T00:00:00Z"`))
	require.False(t, inside(RowRanges("lt", "2026-12-31"), `"2026-12-31T00:00:00Z"`))
	require.True(t, inside(RowRanges("gt", "2026-12-31T01:00:00+01:00"), `"2026-12-31T00:00:00.5Z"`))
	require.True(t, inside(RowRanges("gte", "2026-12-31"), `"2027-01-01"`))
	require.False(t, inside(RowRanges("gt", "5"), `true`), "other kinds are not comparable")
	require.True(t, inside(RowRanges("gt", "a"), "\"\U0010ffffz\""), "no text is too large")
}
