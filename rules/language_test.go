package rules

import (
	"bufio"
	"fmt"
	"math/big"
	"math/rand"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func testLines(t testing.TB, name string) (lines []string) {
	t.Helper()
	file, err := os.Open("testdata/" + name)
	require.NoError(t, err)
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	require.NoError(t, scanner.Err())
	return lines
}

func definitionsOf(t testing.TB, functions, definitions []string) *Set {
	t.Helper()
	var changes []Change
	for _, eventType := range []string{orisun.FunctionDefinedEventType, DefinedEventType} {
		from := definitions
		if eventType == orisun.FunctionDefinedEventType {
			from = functions
		}
		for _, definition := range from {
			change, err := ParseChange(eventType, definition)
			require.NoError(t, err, definition)
			changes = append(changes, change)
		}
	}
	set := (*Set)(nil).With(changes...)
	require.NoError(t, set.check())
	return set
}

// dailyInterest is how Ipile accrues a day of interest: a rate for the day, the
// exact amount before and after it, and what that adds in whole cents.
const dailyInterest = `{"rule":"accrue","on":"E",
  "let":{
    "daysInYear":{"$days_between":[{"$date":[{"$year":{"$":"event.from"}},1,1]},{"$date":[{"$add":[{"$year":{"$":"event.from"}},1]},1,1]}]},
    "increment":{"$round":[{"$divide":[{"$":"event.rate"},{"$":"daysInYear"}]},12,"half_up"]},
    "after":{"$round":[{"$add":[{"$":"event.before"},{"$multiply":[{"$":"event.balance"},{"$":"increment"}]}]},8,"half_up"]}},
  "record":[{"__eventType":"F",
    "increment":{"$":"increment"},"after":{"$":"after"},
    "amount":{"$subtract":[{"$round":[{"$":"after"},2,"half_up"]},{"$round":[{"$":"event.before"},2,"half_up"]}]},
    "tax":{"$round":[{"$multiply":[{"$":"event.balance"},{"$":"event.rate"}]},2,"down"]},
    "business":{"$date_in":[{"$":"event.moment"},{"$":"event.zone"}]},
    "end1":{"$call":["period-end",1,{"$":"event.from"}]},
    "end3":{"$call":["period-end",3,{"$":"event.from"}]},
    "end12":{"$call":["period-end",12,{"$":"event.from"}]},
    "us":{"$call":["days-30-360-us",{"$":"event.from"},{"$":"event.to"}]},
    "isda":{"$round":[{"$call":["year-share-isda",{"$":"event.from"},{"$":"event.to"}]},30,"half_even"]}}]}`

// The expected values were calculated by the Go code of Ipile, a core banking
// system, from random inputs.
func TestCalculationsMatchIpile(t *testing.T) {
	set := definitionsOf(t, testLines(t, "functions.jsonl"), []string{dailyInterest})
	for _, line := range testLines(t, "calculations.jsonl") {
		var want, got map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &want))
		facts, err := set.Answer([]Request{{EventType: "E", Data: line}}, now, history{}.find)
		require.NoError(t, err, line)
		require.NoError(t, json.Unmarshal([]byte(facts[0][0].Data), &got))
		for name, value := range got {
			expected := want[name]
			switch name {
			case "us":
				value = fmt.Sprint(value)
			case "isda":
				share, ok := new(big.Rat).SetString(want[name].(string))
				require.True(t, ok)
				expected = share.FloatString(30)
			}
			require.Equal(t, expected, value, "%s of %s", name, line)
		}
	}
}

func TestSplitMatchesALoop(t *testing.T) {
	set := definitionsOf(t, testLines(t, "functions.jsonl"), []string{
		`{"rule":"pay","on":"Pay","let":{"split":{"$call":["pay-oldest-first",{"$":"event.amount"},{"$":"event.debts"}]}},
		  "record":[{"__eventType":"Paid","left":{"$":"split.left"},"paid":{"$":"split.paid"},
		    "interest":{"$sum":"split.paid.interest"},"principal":{"$sum":"split.paid.principal"}}]}`})
	rng := rand.New(rand.NewSource(20261231))
	cents := func(n int) string { return fmt.Sprintf(`"%d.%02d"`, n/100, n%100) }
	for range 500 {
		amount := rng.Intn(9_000_00)
		left, interestPaid, principalPaid := amount, 0, 0
		var debts, paid []string
		for i := range 1 + rng.Intn(30) {
			interest, principal := rng.Intn(50_00), rng.Intn(500_00)
			debts = append(debts, fmt.Sprintf(`{"number":%d,"interest":%s,"principal":%s}`, i+1, cents(interest), cents(principal)))
			interest = min(left, interest)
			left -= interest
			principal = min(left, principal)
			left -= principal
			interestPaid, principalPaid = interestPaid+interest, principalPaid+principal
			paid = append(paid, fmt.Sprintf(`{"interest":%s,"number":%d,"principal":%s}`, cents(interest), i+1, cents(principal)))
		}
		l := &log{T: t, rules: set}
		l.accept("Pay", fmt.Sprintf(`{"amount":%s,"debts":[%s]}`, cents(amount), strings.Join(debts, ",")),
			event{"Paid", fmt.Sprintf(`{"interest":%s,"left":%s,"paid":[%s],"principal":%s}`, cents(interestPaid), cents(left), strings.Join(paid, ","), cents(principalPaid))})
	}
}

// resultOf records one expression over the data of an event.
func resultOf(t *testing.T, expression, data string, functions ...string) (string, error) {
	t.Helper()
	rule, err := Parse(`{"rule":"r","on":"E","record":[{"__eventType":"F","v":` + expression + `}]}`)
	if err != nil {
		return "", fmt.Errorf("parse: %w", err)
	}
	changes := []Change{{eventType: DefinedEventType, name: "r", rule: rule}}
	for _, definition := range functions {
		change, err := ParseChange(orisun.FunctionDefinedEventType, definition)
		require.NoError(t, err, definition)
		changes = append(changes, change)
	}
	facts, err := (*Set)(nil).With(changes...).Answer([]Request{{EventType: "E", Data: data}}, now, history{}.find)
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(strings.TrimPrefix(facts[0][0].Data, `{"v":`), "}"), nil
}

func TestOperators(t *testing.T) {
	const data = `{"a":7,"b":-2,"t":"7","m":"10.50","n":"2.5","day":"2024-01-31","leap":"2024-02-29","at":"2026-12-31T23:30:00Z","later":"2026-12-31T23:30:00.5Z",
		"flag":true,"o":{"x":1,"y":null,"b.c":[1,2]},"l":[3,1,2],"text":"word","null":null,"key":"x","feb":"2023-02-29","zone":"Nowhere/City","zero":"0.00","none":0}`
	for _, tc := range []struct{ expression, want string }{ // "!" starts an expected error
		{`{"$multiply":[{"$":"event.a"},{"$":"event.b"}]}`, `-14`},
		{`{"$multiply":[{"$":"event.m"},{"$":"event.n"}]}`, `"26.250"`},
		{`{"$multiply":[{"$":"event.t"},{"$":"event.b"}]}`, `"-14"`},
		{`{"$add":[{"$":"event.m"},"1.50"]}`, `"12.00"`},
		{`{"$subtract":["10.5",{"$":"event.m"}]}`, `"0.00"`},
		{`{"$divide":[6,3]}`, `!use $round`}, // whether it divides evenly must not matter
		{`{"$divide":[6,{"$subtract":[1,1]}]}`, `!cannot divide by zero`},
		{`{"$round":[{"$divide":[2,3]},4,"half_up"]}`, `"0.6667"`},
		{`{"$round":[{"$divide":[2,3]},4,"down"]}`, `"0.6666"`},
		{`{"$round":[{"$divide":[-2,3]},4,"down"]}`, `"-0.6666"`},
		{`{"$round":[{"$divide":[-1,3]},4,"up"]}`, `"-0.3334"`},
		{`{"$round":["2.5",0,"half_up"]}`, `"3"`},
		{`{"$round":["-2.5",0,"half_up"]}`, `"-3"`},
		{`{"$round":["2.5",0,"half_even"]}`, `"2"`},
		{`{"$round":["3.5",0,"half_even"]}`, `"4"`},
		{`{"$round":["2.51",0,"half_even"]}`, `"3"`},
		{`{"$round":["-0.004",2,"half_up"]}`, `"0.00"`},
		{`{"$round":[{"$divide":[7,2]},0,"up"]}`, `4`},
		{`{"$round":[7,2,"up"]}`, `"7.00"`},
		{`{"$round":[7,-1,"up"]}`, `!cannot be negative`},
		{`{"$round":[7,"0.5","up"]}`, `!must be a whole number`},
		{`{"$round":[7,1001,"up"]}`, `!is too large`},
		{`{"$max":[{"$":"event.a"},{"$":"event.b"}]}`, `7`},
		{`{"$min":["10.5",{"$":"event.m"}]}`, `"10.5"`},
		{`{"$max":[{"$":"event.day"},{"$":"event.leap"}]}`, `"2024-02-29"`},
		{`{"$min":[{"$":"event.later"},{"$":"event.at"}]}`, `"2026-12-31T23:30:00Z"`},
		{`{"$max":[{"$":"event.day"},{"$":"event.a"}]}`, `!cannot compare a date with a number`},
		{`{"$less_than":[{"$":"event.day"},{"$":"event.at"}]}`, `!cannot compare a date with a moment`},
		{`{"$less_than":[{"$":"event.at"},{"$":"event.later"}]}`, `true`},
		{`{"$less_than":["2026-12-31T23:30:00+01:00",{"$":"event.at"}]}`, `true`},
		{`{"$less_than":[{"$":"event.m"},"9.99"]}`, `false`},
		{`{"$at_most":[{"$":"event.day"},"2024-01-31"]}`, `true`},
		{`{"$at_most":[{"$":"event.feb"},"2024-01-31"]}`, `!"event.feb" must be a date`},
		{`{"$at_most":[{"$":"event.text"},1]}`, `!"event.text" must be a number`},
		{`{"$equal":[{"$add":["10.5",0]},{"$":"event.m"}]}`, `true`}, // calculated
		{`{"$equal":["10.5",{"$":"event.m"}]}`, `false`},             // as written
		{`{"$equal":[{"$":"event.zero"},0]}`, `true`},                // a number is an amount
		{`{"$equal":[-2,{"$":"event.b"}]}`, `true`},
		{`{"$equal":[{"$":"event.m"},10]}`, `false`},
		{`{"$equal":[{"$":"event.zero"},"0"]}`, `false`},
		{`{"$equal":[{"$":"event.zero"},{"$":"event.none"}]}`, `false`},
		{`{"$equal":[{"$":"event.text"},0]}`, `false`},
		{`{"$equal":[{"$":"event.flag"},1]}`, `false`},
		{`{"$equal":[{"$":"event.gone"},0]}`, `false`},
		{`{"$let":{"none":0},"in":{"$equal":[{"$":"none"},{"$":"event.zero"}]}}`, `true`},
		{`{"$equal":[{"$if":[{"$":"event.flag"},0,1]},{"$":"event.zero"}]}`, `true`},
		{`{"$date":[2024,2,29]}`, `"2024-02-29"`},
		{`{"$date":[2023,2,29]}`, `!2023-2-29 is not a date`},
		{`{"$date":[0,1,1]}`, `!outside the years`},
		{`{"$year":{"$":"event.leap"}}`, `2024`},
		{`{"$month":{"$":"event.leap"}}`, `2`},
		{`{"$day":{"$":"event.leap"}}`, `29`},
		{`{"$add_months":[{"$":"event.day"},1]}`, `"2024-02-29"`},
		{`{"$add_months":[{"$":"event.day"},-2]}`, `"2023-11-30"`},
		{`{"$add_months":[{"$":"event.day"},12]}`, `"2025-01-31"`},
		{`{"$add_days":[{"$":"event.leap"},1]}`, `"2024-03-01"`},
		{`{"$add_days":[{"$":"event.leap"},4000000]}`, `!outside the years`},
		{`{"$add_days":[{"$":"event.leap"},"0.5"]}`, `!must be a whole number`},
		{`{"$days_between":[{"$":"event.day"},{"$":"event.leap"}]}`, `29`},
		{`{"$days_between":[{"$":"event.leap"},{"$":"event.day"}]}`, `-29`},
		{`{"$date_in":[{"$":"event.at"},"Africa/Lagos"]}`, `"2027-01-01"`},
		{`{"$date_in":[{"$":"event.at"},"America/New_York"]}`, `"2026-12-31"`},
		{`{"$date_in":[{"$":"event.__dateCreated"},"UTC"]}`, `"2026-12-31"`},
		{`{"$date_in":[{"$":"event.day"},"UTC"]}`, `!must be a moment`},
		{`{"$date_in":[{"$":"event.at"},{"$":"event.zone"}]}`, `!is not a time zone`},
		{`{"$date_in":[{"$":"event.at"},"Local"]}`, `!is not a time zone`},
		{`{"$if":[{"$":"event.flag"},1,{"$":"event.gone"}]}`, `1`}, // the other side is never read
		{`{"$if":[{"$not":{"$":"event.flag"}},1,{"$":"event.gone"}]}`, `!there is no value for $if`},
		{`{"$if":[{"$":"event.a"},1,2]}`, `!"event.a" must be true or false`},
		{`{"$all":[true,{"$":"event.flag"}]}`, `true`},
		{`{"$all":[false,{"$":"event.gone"}]}`, `false`},
		{`{"$all":[true,{"$":"event.gone"}]}`, `!"event.gone" is missing`},
		{`{"$any":[true,{"$":"event.gone"}]}`, `true`},
		{`{"$default":[{"$":"event.gone"},{"$default":[{"$":"event.null"},5]}]}`, `5`},
		{`{"$default":[{"$":"event.a"},{"$":"event.gone"}]}`, `7`},
		{`{"$get":[{"$":"event.o"},{"$":"event.key"}]}`, `1`},
		{`{"$get":[{"$":"event.o"},"b.c"]}`, `[1,2]`},
		{`{"$":"event.o.b.c"}`, `[1,2]`},
		{`{"$default":[{"$get":[{"$":"event.o"},"y"]},0]}`, `0`},
		{`{"$default":[{"$get":[{"$":"event.gone"},"y"]},0]}`, `0`},
		{`{"$get":[{"$":"event.l"},"y"]}`, `!"event.l" must be an object`},
		{`{"$set":[{"$":"event.o"},"x",{"z":[]}]}`, `{"b.c":[1,2],"x":{"z":[]},"y":null}`},
		{`{"$set":[{},7,1]}`, `{"7":1}`},
		{`{"$merge":[{"$":"event.o"},{"x":2,"z":3}]}`, `{"b.c":[1,2],"x":2,"y":null,"z":3}`},
		{`{"$entries":{"b":1,"a":{"$":"event.t"}}}`, `[{"name":"a","value":"7"},{"name":"b","value":1}]`},
		{`{"$append":[{"$":"event.l"},[4]]}`, `[3,1,2,[4]]`},
		{`{"$join":[["a",{"$":"event.a"},"1.50",true,{"$add_days":["2024-02-28",1]},{"$add":["0.10",1]}],"/"]}`, `"a/7/1.50/true/2024-02-29/1.10"`},
		{`{"$join":[{"$":"event.l"},", "]}`, `"3, 1, 2"`},
		{`{"$join":[["é\u0022\n"," "],""]}`, `"é\"\n "`},
		{`{"$equal":[{"$join":[["a","b"],"<"]},"a<b"]}`, `true`},
		{`{"$join":[[],"/"]}`, `""`},
		{`{"$join":[["",""],"/"]}`, `"/"`},
		{`{"$add":[{"$join":[["1","5"],"."]},1]}`, `"2.5"`}, // text can be a number, as everywhere
		{`{"$year":{"$join":[["2024","02","29"],"-"]}}`, `2024`},
		{`{"$equal":[{"$join":[["a","b"],"/"]},"a/b"]}`, `true`},
		{`{"$join":[["a",{"$":"event.gone"}],"/"]}`, `!"event.gone" is missing`},
		{`{"$join":[["a",{"$":"event.l"}],"/"]}`, `!item 2: must be a string`},
		{`{"$join":[["a",{"$divide":[1,3]}],"/"]}`, `!item 2: `},
		{`{"$join":[{"$":"event.a"},"/"]}`, `!"event.a" must be a list`},
		{`{"$range":[-1,2]}`, `[-1,0,1,2]`},
		{`{"$range":[2,1]}`, `[]`},
		{`{"$range":[1,100000000000]}`, `!at most 10000000 steps`},
		{`{"$fold":{"in":{"$":"event.l"},"as":"n","start":0,"next":{"$max":[{"$":"n"},{"$":"so_far"}]}}}`, `3`},
		{`{"$fold":{"in":[],"as":"n","start":{"$":"event.a"},"next":{"$":"n"}}}`, `7`},
		{`{"$fold":{"in":{"$":"event.gone"},"as":"n","start":0,"next":{"$":"n"}}}`, `!"event.gone" is missing`},
		{`{"$fold":{"in":{"$":"event.o"},"as":"n","start":0,"next":{"$":"n"}}}`, `!"event.o" must be a list`},
		// Folds within folds, where the inner so_far hides the outer one.
		{`{"$fold":{"in":[1,2],"as":"a","start":0,"next":{"$let":{"outer":{"$":"so_far"}},"in":{"$fold":{"in":[10,20],"as":"b","start":{"$":"outer"},"next":{"$add":[{"$":"so_far"},{"$multiply":[{"$":"a"},{"$":"b"}]}]}}}}}}`, `90`},
		{`{"$let":{"z":2,"a":{"$multiply":[{"$":"m"},{"$":"z"}]},"m":{"$add":[{"$":"z"},1]}},"in":[{"$":"a"},{"$":"m"},{"$":"z"}]}`, `[6,3,2]`},
		{`{"$let":{"a":{"$":"event.gone"}},"in":{"$default":[{"$":"a"},1]}}`, `1`},
		{`{"$let":{"a":{"$":"event.gone"}},"in":{"$add":[{"$":"a"},1]}}`, `!"a" is missing`},
		{`{"$sum":"event.o.b.c"}`, `!`},
		{`{"x":[1,{"y":{"$":"event.flag"}}],"w":{}}`, `{"w":{},"x":[1,{"y":true}]}`},
		{`{"x":{"$":"event.gone"}}`, `!field "x": "event.gone" is missing`},
		{`{"$":"event.o"}`, `{"x":1,"y":null,"b.c":[1,2]}`},
	} {
		got, err := resultOf(t, tc.expression, data)
		if reason, failing := strings.CutPrefix(tc.want, "!"); failing {
			require.Error(t, err, tc.expression)
			require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%s: %v", tc.expression, err)
			require.ErrorContains(t, err, reason, tc.expression)
			continue
		}
		require.NoError(t, err, tc.expression)
		require.Equal(t, tc.want, got, tc.expression)
	}
	whole, err := resultOf(t, `{"$":"event"}`, ` {"b":1, "a":2} `)
	require.NoError(t, err)
	require.Equal(t, `{"b":1, "a":2}`, whole)
}

func TestExpressionsThatCannotWorkAreRefused(t *testing.T) {
	for expression, reason := range map[string]string{
		`{"$add":[{"$date":[2024,1,1]},1]}`: "must be a number, not a date",
		`{"$add":["word",1]}`:               "must be a number, not text",
		`{"$add":["01",1]}`:                 "must be a number",
		`{"$add":["-0.0",1]}`:               "must be a number",
		`{"$add":["1.",1]}`:                 "must be a number",
		`{"$add":[".5",1]}`:                 "must be a number",
		`{"$add":["1e2",1]}`:                "must be a number",
		`{"$year":"2023-02-29"}`:            "must be a date, not text",
		`{"$less_than":["2024-01-01",1]}`:   "cannot compare a date with a number",
		`{"$less_than":[{"$max":["2024-01-01",{"$":"event.a"}]},1]}`: "cannot compare a date with a number",
		`{"$round":[1,2]}`:                                           "3 operands",
		`{"$round":[1,2,"half"]}`:                                    `"half_up", "half_even", "down", or "up"`,
		`{"$if":[1,2,3]}`:                                            "must be a condition, not a number",
		`{"$all":[]}`:                                                "must not be empty",
		`{"$append":[1,2]}`:                                          "must be a list",
		`{"$join":["a","b"]}`:                                        "must be a list, not text",
		`{"$join":[["a"],["b"]]}`:                                    "must be a single value, not a list",
		`{"$join":[["a"]]}`:                                          "2 operands",
		`{"$not":{"$join":[["a"],""]}}`:                              "must be a condition",
		`{"$entries":[1]}`:                                           "must be an object",
		`{"$let":{"a":1}}`:                                           `needs "in" beside it`,
		`{"$let":{},"in":1}`:                                         "at least one step",
		`{"$let":{"a":1},"in":{"$":"a"},"x":1}`:                      "exactly one operator",
		`{"$let":{"a":{"$":"b"},"b":{"$":"a"}},"in":1}`:              `"a" depends on itself`,
		`{"$let":{"event":1},"in":1}`:                                "always names the request",
		`{"$let":{"so_far":1},"in":1}`:                               "always names what $fold",
		`{"$let":{"a":1},"in":{"$let":{"a":2},"in":{"$":"a"}}}`:      "already has a meaning",
		`{"$fold":{"in":[1],"as":"n","start":0}}`:                    "are required",
		`{"$fold":{"in":[1],"as":"so_far","start":0,"next":1}}`:      "always names what $fold",
		`{"$fold":{"in":[1],"as":"n","start":{"$":"n"},"next":1}}`:   `unknown name "n"`,
		`{"$fold":{"in":1,"as":"n","start":0,"next":1}}`:             "must be a list",
		`{"$fold":{"in":[1],"as":"n","start":0,"next":1,"until":1}}`: "unknown field",
		`{"$":"so_far"}`:                                             `unknown name "so_far"`,
		`{"$call":[]}`:                                               "name of a function",
		`{"$call":[{"$":"event.f"}]}`:                                "name of the function",
		`{"$new_id":"ulid"}`:                                         `must be "uuid"`,
		`{"a":1,"$add":[1,1]}`:                                       "exactly one operator",
		`{"$":"event..a"}`:                                           "name.field",
		`[1,{"$nope":1}]`:                                            "item 2: $nope: unknown operator",
	} {
		_, err := resultOf(t, expression, `{}`)
		require.ErrorContains(t, err, "parse: invalid rule", expression)
		require.ErrorContains(t, err, reason, expression)
	}
	for _, definition := range []string{
		`{"rule":"r","on":"E","require":[{"c":{"$equal":[{"$new_id":"uuid"},1]}}]}`,
		`{"rule":"r","on":"E","let":{"id":{"$new_id":"uuid"},"same":{"$":"id"}},"find":{"l":[{"a":{"$":"same"}}]},"record":[{"__eventType":"F","a":{"$":"l.a"}}]}`,
		`{"rule":"r","on":"E","let":{"unused":1},"record":[{"__eventType":"F"}]}`,
		`{"rule":"r","on":"E","let":{"a":{"$":"b"},"b":{"$":"a"}},"record":[{"__eventType":"F","a":{"$":"a"}}]}`,
		`{"rule":"r","on":"E","let":{"l":1},"find":{"l":[{"a":1}]},"record":[{"__eventType":"F","a":{"$":"l"}}]}`,
		`{"rule":"r","on":"E","let":{"a":1},"record":[{"__eventType":"F","a":{"$let":{"a":2},"in":{"$":"a"}},"b":{"$":"a"}}]}`,
		`{"rule":"r","on":"E","let":{"a":{"$":"l.b"}},"find":{"l":[{"a":{"$":"a"}}]},"record":[{"__eventType":"F","a":{"$":"l.a"}}]}`,
		`{"rule":"r","on":"E","find":{"l":[{"a":{"$at_most":"10"}}]},"record":[{"__eventType":"F","a":{"$":"l.a"}}]}`,
		`{"rule":"r","on":"E","find":{"l":[{"a":{"$at_most":"word"}}]},"record":[{"__eventType":"F","a":{"$":"l.a"}}]}`,
		`{"rule":"r","on":"E","find":{"l":[{"a":{"$at_most":1,"$less_than":2}}]},"record":[{"__eventType":"F","a":{"$":"l.a"}}]}`,
	} {
		_, err := Parse(definition)
		require.Error(t, err, definition)
	}
}

// Databases do not keep the order of fields, so no meaning may depend on it.
func TestOrderOfFieldsHasNoMeaning(t *testing.T) {
	var shuffled func(rng *rand.Rand, v any) string
	shuffled = func(rng *rand.Rand, v any) string {
		switch v := v.(type) {
		case map[string]any:
			var fields []string
			for name, field := range v {
				fields = append(fields, fmt.Sprintf("%q:%s", name, shuffled(rng, field)))
			}
			rng.Shuffle(len(fields), func(i, j int) { fields[i], fields[j] = fields[j], fields[i] })
			return "{" + strings.Join(fields, ",") + "}"
		case []any:
			var items []string
			for _, item := range v {
				items = append(items, shuffled(rng, item))
			}
			return "[" + strings.Join(items, ",") + "]"
		}
		encoded, err := json.Marshal(v)
		require.NoError(t, err)
		return string(encoded)
	}
	rng := rand.New(rand.NewSource(1))
	shuffle := func(definitions []string) (result []string) {
		for _, definition := range definitions {
			var parsed any
			require.NoError(t, json.Unmarshal([]byte(definition), &parsed))
			result = append(result, shuffled(rng, parsed))
		}
		return result
	}
	line := testLines(t, "calculations.jsonl")[0]
	functions := testLines(t, "functions.jsonl")
	want := map[string]any{}
	for i := range 50 {
		facts, err := definitionsOf(t, shuffle(functions), shuffle([]string{dailyInterest})).Answer([]Request{{EventType: "E", Data: line}}, now, history{}.find)
		require.NoError(t, err)
		got := map[string]any{}
		require.NoError(t, json.Unmarshal([]byte(facts[0][0].Data), &got))
		if i == 0 {
			want = got
		}
		require.Equal(t, want, got)
	}
}

func TestFunctionDefinitions(t *testing.T) {
	define := func(eventType, data string) Request {
		change, err := ParseChange(eventType, data)
		require.NoError(t, err, data)
		return Request{EventType: eventType, Data: data, Change: &change}
	}
	function := func(name, of, is string) Request {
		return define(orisun.FunctionDefinedEventType, fmt.Sprintf(`{"function":%q,"of":%s,"is":%s}`, name, of, is))
	}
	rule := func(expression string) Request {
		return define(DefinedEventType, `{"rule":"r","on":"E","record":[{"__eventType":"F","v":`+expression+`}]}`)
	}
	retire := define(orisun.FunctionRetiredEventType, `{"function":"double","why":"unused"}`)
	var set *Set
	apply := func(requests ...Request) error {
		if _, err := set.Answer(requests, now, history{}.find); err != nil {
			return err
		}
		for _, request := range requests {
			set = set.With(*request.Change)
		}
		return nil
	}
	result := func() string {
		facts, err := set.Answer([]Request{{EventType: "E", Data: `{"n":4}`}}, now, history{}.find)
		require.NoError(t, err)
		return facts[0][0].Data
	}
	const call = `{"$call":["double",{"$":"event.n"}]}`
	requireViolation(t, apply(rule(call)), `rule "r" calls function "double", which is not defined`)
	// The order within one save does not matter.
	require.NoError(t, apply(rule(call), function("double", `["n"]`, `{"$add":[{"$":"n"},{"$":"n"}]}`)))
	require.Equal(t, `{"v":8}`, result())
	require.NoError(t, apply(function("double", `["n"]`, `{"$multiply":[{"$":"n"},20]}`)))
	require.Equal(t, `{"v":80}`, result(), "a rule follows the latest definition")

	requireViolation(t, apply(retire), "which is not defined")
	requireViolation(t, apply(function("double", `[]`, `1`)), `calls function "double" with 1 values instead of 0`)
	require.NoError(t, apply(function("double", `[]`, `2`), rule(`{"$call":["double"]}`)))
	require.Equal(t, `{"v":2}`, result())
	require.NoError(t, apply(rule(`1`), retire))

	requireViolation(t, apply(function("a", `[]`, `{"$call":["a"]}`)), `function "a" calls itself`)
	requireViolation(t, apply(function("a", `[]`, `{"$call":["b"]}`), function("b", `[]`, `[{"$call":["a"]}]`)), `calls itself`)
	var chain []Request
	for i := range maxCallDepth {
		body := `1`
		if i > 0 {
			body = fmt.Sprintf(`{"$call":["f%d"]}`, i-1)
		}
		chain = append(chain, function(fmt.Sprintf("f%d", i), `[]`, body))
	}
	require.NoError(t, apply(chain...))
	requireViolation(t, apply(function("g", `[]`, fmt.Sprintf(`{"$call":["f%d"]}`, maxCallDepth-1))), "deeper than 100 functions")
	requireViolation(t, apply(function("0", `[]`, fmt.Sprintf(`{"$call":["f%d"]}`, maxCallDepth-1))), "deeper than 100 functions")

	for _, data := range []string{
		`{`, `{}`, `{"function":"f","is":1}`, `{"function":"f","of":[]}`, `{"function":"","of":[],"is":1}`, `{"function":"f","of":["a"],"is":1}`,
		`{"function":"f","of":["a","a"],"is":{"$":"a"}}`, `{"function":"f","of":["so_far"],"is":{"$":"so_far"}}`, `{"function":"f","of":["event"],"is":{"$":"event"}}`,
		`{"function":"f","of":[],"is":{"$":"event.a"}}`, `{"function":"f","of":[],"is":{"$new_id":"uuid"}}`, `{"function":"f","of":[],"is":1,"x":1}`, `{"function":"f","of":"a","is":1}`,
	} {
		_, err := ParseChange(orisun.FunctionDefinedEventType, data)
		require.Error(t, err, data)
	}
	_, err := ParseChange(orisun.FunctionRetiredEventType, `{"rule":"f"}`)
	require.ErrorContains(t, err, "function is required")
}

// Work that would hold the write lock for long is refused, wherever it hides.
func TestWorkIsBounded(t *testing.T) {
	double := []string{`{"function":"f0","of":[],"is":1}`}
	for i := range 60 {
		double = append(double, fmt.Sprintf(`{"function":"f%d","of":[],"is":{"$add":[{"$call":["f%d"]},{"$call":["f%d"]}]}}`, i+1, i, i))
	}
	folds := 0
	fold := func(times int, start, next string) string {
		folds++
		return fmt.Sprintf(`{"$fold":{"in":{"$range":[1,%d]},"as":"i%d","start":%s,"next":%s}}`, times, folds, start, next)
	}
	start := time.Now()
	for name, tc := range map[string]struct{ expression, reason string }{
		"calls":        {`{"$call":["f60"]}`, "at most 10000000 steps"},
		"folds":        {fold(10_000, `0`, fold(10_000, `0`, `{"$add":[{"$":"so_far"},1]}`)), "at most 10000000 steps"},
		"shared parts": {fold(60, `1`, `[{"$":"so_far"},{"$":"so_far"}]`), "at most 10000000 steps"},
		"depth":        {fold(1000, `1`, `[{"$":"so_far"}]`), "nests deeper than 200 levels"},
		"digits":       {fold(60, `2`, `{"$multiply":[{"$":"so_far"},{"$":"so_far"}]}`), "more than 1000 digits"},
		"fractions":    {fold(60, `{"$divide":[1,3]}`, `{"$multiply":[{"$":"so_far"},{"$":"so_far"}]}`), "more than 1000 digits"},
		"decimals":     {fold(60, `"0.1"`, `{"$multiply":[{"$":"so_far"},{"$":"so_far"}]}`), "more than 1000 digits"},
		"long text":    {fold(60, `"ab"`, `{"$join":[[{"$":"so_far"},{"$":"so_far"}],""]}`), "more than 65536 bytes"},
		"much text":    {fold(1_000_000, `"ab"`, `{"$join":[[{"$":"so_far"},"b"],""]}`), "at most 10000000 steps"},
		"long lists":   {fold(1_000_000, `[]`, `{"$append":[{"$":"so_far"},1]}`), "at most 10000000 steps"},
	} {
		_, err := resultOf(t, tc.expression, `{}`, double...)
		requireViolation(t, err, tc.reason)
		t.Log(name, time.Since(start))
	}
	require.Less(t, time.Since(start), 60*time.Second)
}

func TestNewIDs(t *testing.T) {
	set := setOf(t, `{"rule":"r","on":"E","let":{"shared":{"$new_id":"uuid"}},"record":[
		{"__eventType":"F","shared":{"$":"shared"},"own":{"$new_id":"uuid"}},{"__eventType":"G","shared":{"$":"shared"},"own":{"$new_id":"uuid"}}]}`)
	const created = "2020-02-03T04:05:06.789Z"
	facts, err := set.Answer([]Request{{EventType: "E", Data: `{}`}, {EventType: "E", Data: `{}`}}, created, history{}.find)
	require.NoError(t, err)
	seen := map[string]int{}
	for _, fact := range append(facts[0], facts[1]...) {
		var ids map[string]string
		require.NoError(t, json.Unmarshal([]byte(fact.Data), &ids))
		for _, text := range ids {
			seen[text]++
			id, err := uuid.Parse(text)
			require.NoError(t, err)
			require.Equal(t, uuid.Version(7), id.Version())
			require.Equal(t, uuid.RFC4122, id.Variant())
			seconds, nanos := id.Time().UnixTime()
			require.Equal(t, created, time.Unix(seconds, nanos).UTC().Truncate(time.Millisecond).Format(time.RFC3339Nano))
		}
	}
	require.Len(t, seen, 6, "one shared and two own ids for each request")
}

// A step is worked out only if something needs it.
func TestLet(t *testing.T) {
	l := &log{T: t, rules: setOf(t, `{"rule":"r","on":"E",
		"find":{"terms":[{"__eventType":"Terms","product":{"$":"account.product"},"starts":{"$at_most":{"$":"today"}}}],
		        "account":[{"__eventType":"Opened","account":{"$":"event.account"}}]},
		"let":{"today":{"$date_in":[{"$":"event.__dateCreated"},"Africa/Lagos"]},"fee":{"$multiply":[{"$":"terms.fee"},2]},"late":{"$less_than":[{"$":"event.due"},{"$":"today"}]}},
		"when":{"$":"late"},"require":[{"fee is small":{"$at_most":[{"$":"fee"},10]}}],
		"record":[{"__eventType":"Charged","fee":{"$":"fee"},"on":{"$":"today"}}]}`), events: history{
		{"Opened", `{"account":"a","product":"p"}`}, {"Opened", `{"account":"b","product":"q"}`}, {"Opened", `{"account":"c","product":"r"}`},
		{"Terms", `{"product":"p","starts":"2026-01-01","fee":3}`}, {"Terms", `{"product":"p","starts":"2027-01-01","fee":4}`}, {"Terms", `{"product":"q","starts":"2020-01-01","fee":9}`},
	}}
	l.accept("E", `{"account":"a","due":"2026-12-30"}`, event{"Charged", `{"fee":6,"on":"2026-12-31"}`})
	l.accept("E", `{"account":"c","due":"2026-12-31"}`) // not late, so nothing asks for the missing terms
	l.refuse("E", `{"account":"b","due":"2026-12-30"}`, `"fee is small" does not hold`)
	l.refuse("E", `{"account":"c","due":"2026-12-30"}`, `"fee": no earlier event matches "terms"`)
	l.refuse("E", `{"due":"2026-12-30"}`, `lookup "account": "event.account" is missing`)
}

func TestLimitedLookups(t *testing.T) {
	rule := func(limits string) *Set {
		return setOf(t, `{"rule":"r","on":"E","find":{"l":[{"__eventType":"L","k":{"$":"event.k"},"v":`+limits+`}]},"record":[{"__eventType":"F","n":{"$default":[{"$":"l.n"},0]}}]}`)
	}
	events := history{{"L", `{"k":1,"v":"2026-01-01","n":1}`}, {"L", `{"k":1,"v":"2026-03-01","n":2}`}, {"L", `{"k":1,"v":"2026-02-01","n":3}`},
		{"L", `{"k":2,"v":9,"n":4}`}, {"L", `{"k":2,"v":10,"n":5}`}, {"L", `{"k":3,"v":"9","n":6}`}, {"L", `{"k":4,"n":7}`}}
	for _, tc := range []struct{ limits, data, want string }{
		{`{"$at_most":{"$":"event.v"}}`, `{"k":1,"v":"2026-01-31"}`, `1`},
		{`{"$at_most":{"$":"event.v"}}`, `{"k":1,"v":"2026-02-01"}`, `3`},
		{`{"$at_most":{"$":"event.v"}}`, `{"k":1,"v":"2025-01-01"}`, `0`},
		{`{"$at_least":{"$":"event.v"}}`, `{"k":1,"v":"2026-02-02"}`, `2`},
		{`{"$at_least":"2026-01-15","$at_most":"2026-02-15"}`, `{"k":1}`, `3`},
		{`{"$at_most":{"$add_days":[{"$":"event.v"},-1]}}`, `{"k":1,"v":"2026-02-01"}`, `1`},
		{`{"$at_most":{"$add":[{"$":"event.v"},0]}}`, `{"k":2,"v":9}`, `4`},
		{`{"$at_most":10}`, `{"k":2}`, `5`},
		{`{"$at_most":10}`, `{"k":4}`, `0`},
		{`{"$at_most":{"$":"event.v"}}`, `{"k":2,"v":"9"}`, `!cannot be put in order`},
		{`{"$at_most":{"$":"event.v"}}`, `{"k":1,"v":"2026-02-30"}`, `!"event.v" must be a date or a JSON number`},
		{`{"$at_most":{"$":"event.v"}}`, `{"k":1}`, `!"event.v" is missing`},
		{`{"$at_least":"2026-01-01"}`, `{"k":2}`, `0`},
		{`{"$at_most":95}`, `{"k":3}`, `!field "v" of the event it finds`},
	} {
		for _, pending := range []bool{false, true} {
			l := &log{T: t, rules: rule(tc.limits), events: events}
			requests := history{{"E", tc.data}}
			if pending { // the same events, but earlier in the same save
				l.events, requests = nil, append(append(history{}, events...), requests...)
			}
			err := l.save(requests...)
			if reason, failing := strings.CutPrefix(tc.want, "!"); failing {
				requireViolation(t, err, reason)
				continue
			}
			require.NoError(t, err, "%v", tc)
			require.Equal(t, `{"n":`+tc.want+`}`, l.events[len(l.events)-1].data, "%v pending=%v", tc, pending)
		}
	}
}

// amount reads a whole number that may be text.
type amount int64

func (a *amount) UnmarshalJSON(raw []byte) error {
	_, err := fmt.Sscan(strings.Trim(string(raw), `"`), (*int64)(a))
	return err
}

// Ipile spreads a repayment over instalments in the order of the contract, and
// gives back interest that a back-dated payment shows was never owed. Its Go code
// calculated the expected results.
func TestRepaymentsMatchIpile(t *testing.T) {
	type debt struct {
		DueDate             string
		Principal, Interest amount
	}
	type result struct {
		Paid, Unpaid                                                    map[string]debt
		NotDue, GivenBack, Lowered, Principal, Interest, NotDueInterest amount
		Base                                                            struct{ Since, Exact string }
	}
	set := definitionsOf(t, testLines(t, "repayment_functions.jsonl"), []string{`{"rule":"repay","on":"Repay","record":[{"__eventType":"Repaid",
		"result":{"$call":["pay-part",{"$":"event.loan"},{"$":"event.state"},{"$":"event.effective"},{"$":"event.amount"}]}}]}`})
	for _, line := range testLines(t, "repayments.jsonl") {
		var given struct{ Want result }
		require.NoError(t, json.Unmarshal([]byte(line), &given))
		facts, err := set.Answer([]Request{{EventType: "Repay", Data: line}}, now, history{}.find)
		require.NoError(t, err, line)
		var fact struct {
			Result struct {
				result
				Instalments []struct {
					debt
					Number                      int
					PaidPrincipal, PaidInterest amount
				}
			}
		}
		require.NoError(t, json.Unmarshal([]byte(facts[0][0].Data), &fact))
		got := fact.Result.result
		got.Paid, got.Unpaid = map[string]debt{}, map[string]debt{}
		for _, i := range fact.Result.Instalments {
			if i.PaidPrincipal != 0 || i.PaidInterest != 0 {
				got.Paid[fmt.Sprint(i.Number)] = debt{Principal: i.PaidPrincipal, Interest: i.PaidInterest}
			}
			if i.Principal != 0 || i.Interest != 0 {
				got.Unpaid[fmt.Sprint(i.Number)] = i.debt
			}
		}
		require.Equal(t, given.Want, got, line)
	}
}
