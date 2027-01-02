package storagecontract

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/views"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

// Clock is a source of time that a test sets.
type Clock struct{ at atomic.Int64 }

func (c *Clock) Set(moment string) {
	at, err := time.Parse(time.RFC3339, moment)
	if err != nil {
		panic(err)
	}
	c.at.Store(at.UnixNano())
}

func (c *Clock) Now() time.Time { return time.Unix(0, c.at.Load()).UTC() }

// ReactionStore is an embedded store.
type ReactionStore interface {
	PreviewView(ctx context.Context, boundary, definition string, limit int) (views.ViewPreview, error)
	PreviewReaction(ctx context.Context, boundary, definition string, limit int) (views.ReactionPreview, error)
}

// FeeDefinitions charge every account on the day after each month.
var FeeDefinitions = [][2]string{
	{"$FunctionDefined", `{"function":"month-end","of":["day"],"is":{"$add_days":[{"$add_months":[{"$date":[{"$year":{"$":"day"}},{"$month":{"$":"day"}},1]},1]},-1]}}`},
	{"$TypeDefined", `{"type":"ChargeFee","fields":{"charge":{"is":"uuid"},"account":{"is":"text"},"period":{"is":"date"}}}`},
	{"$RuleDefined", `{"rule":"open-account","on":"OpenAccount","id":"account","let":{"charge":{"$new_id":"uuid"}},"record":[{"__eventType":"AccountOpened","account":{"$":"event.account"},"charge":{"$":"charge"},"period":{"$":"event.period"}}]}`},
	{"$RuleDefined", `{"rule":"charge-fee","on":"ChargeFee","id":"charge",
	  "find":{"last":[{"__eventType":["AccountOpened","FeeCharged"],"account":{"$":"event.account"}}],"frozen":[{"__eventType":["AccountFrozen","AccountReleased"],"account":{"$":"event.account"}}]},
	  "require":[{"the period has ended":{"$less_than":[{"$":"event.period"},{"$date_in":[{"$":"event.__dateCreated"},"Africa/Lagos"]}]}},
	    {"the account is not frozen":{"$not":{"$equal":[{"$":"frozen.__eventType"},"AccountFrozen"]}}},
	    {"it is the next charge":{"$equal":[{"$default":[{"$":"last.nextCharge"},{"$":"last.charge"}]},{"$":"event.charge"}]}}],
	  "record":[{"__eventType":"FeeCharged","account":{"$":"event.account"},"period":{"$":"event.period"},"charge":{"$":"event.charge"},
	    "nextPeriod":{"$call":["month-end",{"$add_days":[{"$":"event.period"},1]}]},"nextCharge":{"$new_id":"uuid"}}]}`},
	{"$ViewDefined", `{"view":"fees-to-charge","key":["account"],"indexes":[["due"]],"derive":{"due":{"$add_days":[{"$":"row.period"},1]}},"on":{
	  "AccountOpened":{"rows":{"account":{"$":"event.account"}},"set":{"charge":{"$":"event.charge"},"period":{"$":"event.period"}}},
	  "FeeCharged":{"rows":{"account":{"$":"event.account"}},"set":{"charge":{"$":"event.nextCharge"},"period":{"$":"event.nextPeriod"}}},
	  "AccountClosed":{"rows":{"account":{"$":"event.account"}},"remove":true}}}`},
}

// FeeReaction follows them.
const FeeReaction = `{"reaction":"charge-fees","for":"fees-to-charge","due":"due","time_zone":"Africa/Lagos",
  "save":{"__eventType":"ChargeFee","charge":{"$":"row.charge"},"account":{"$":"row.account"},"period":{"$":"row.period"}}}`

// Reactions checks what reactions do on a storage. The boundary must be empty,
// and the store must date events by the clock.
func Reactions(t *testing.T, store *orisun.OrisunServer, previews ReactionStore, boundary string, clock *Clock) {
	c := &viewClient{t: t, store: store, boundary: boundary}
	must := func(eventType, data string) {
		t.Helper()
		require.NoError(t, c.save(eventType, data))
	}
	refused := func(eventType, data, why string) {
		t.Helper()
		err := c.save(eventType, data)
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		require.ErrorContains(t, err, why)
	}
	charged := func(account string) (periods string) {
		for _, event := range eventsOf(t, store, boundary, "FeeCharged") {
			var fact struct{ Account, Period string }
			require.NoError(t, json.Unmarshal([]byte(event.Data), &fact))
			if fact.Account == account {
				periods = strings.TrimSpace(periods + " " + fact.Period)
			}
		}
		return periods
	}
	becomes := func(want string, get func() string) {
		t.Helper()
		require.Eventually(t, func() bool { return get() == want }, 15*time.Second, 10*time.Millisecond, "want %s", want)
	}
	stays := func(want string, get func() string) {
		t.Helper()
		for range 30 {
			require.Equal(t, want, get())
			time.Sleep(50 * time.Millisecond)
		}
	}

	clock.Set("2026-01-15T12:00:00Z")
	refused(orisun.ReactionDefinedEventType, FeeReaction, `view "fees-to-charge" is not defined`)
	for _, definition := range FeeDefinitions {
		must(definition[0], definition[1])
	}
	t.Run("refuses what cannot work", func(t *testing.T) {
		change := func(old, new string) string {
			require.Contains(t, FeeReaction, old)
			return strings.Replace(FeeReaction, old, new, 1)
		}
		refused(orisun.ReactionDefinedEventType, change(`"due":"due"`, `"due":"charge"`), `needs an index that starts with "charge"`)
		refused(orisun.ReactionDefinedEventType, change(`"due":"due"`, `"due":"duty"`), `"duty" is not a field`)
		refused(orisun.ReactionDefinedEventType, change(`row.period`, `row.perod`), `"row.perod" does not exist`)
		refused(orisun.ReactionDefinedEventType, change(`{"$":"row.charge"}`, `"01890000-0000-7000-8000-000000000000"`), `has to come from the row`)
		refused(orisun.ReactionDefinedEventType, change(`"ChargeFee","charge"`, `"Unknown","charge"`), `a rule on Unknown with an id is required`)
		refused(orisun.ReactionDefinedEventType, change(`ChargeFee`, `FeeCharged`), `it cannot be a request`)
		refused(orisun.ReactionDefinedEventType, change(`,"period":{"$":"row.period"}`, ``), `field "period": is missing`)
		for _, invalid := range []string{change(`{"$":"row.charge"}`, `{"$new_id":"uuid"}`), change(`row.charge`, `event.charge`), change(`Africa/Lagos`, `Lagos`), change(`"due":"due",`, ``)} {
			require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(c.save(orisun.ReactionDefinedEventType, invalid)), invalid)
		}
	})
	must("OpenAccount", `{"account":"a","period":"2026-01-31"}`)
	must("OpenAccount", `{"account":"b","period":"2026-02-28"}`)
	must("AccountFrozen", `{"account":"c"}`)
	must("OpenAccount", `{"account":"c","period":"2026-01-31"}`)
	_, err := c.read(coreeventstore.ViewRead{Name: "fees-to-charge"}, 0)
	require.NoError(t, err)

	t.Run("shows what it would do", func(t *testing.T) {
		clock.Set("2026-01-31T22:59:59Z")
		preview, err := previews.PreviewReaction(t.Context(), boundary, FeeReaction, 1)
		require.NoError(t, err)
		require.Equal(t, [2]int64{0, 3}, [2]int64{preview.Due, preview.Later}, "the day has not begun in Lagos")
		clock.Set("2026-01-31T23:00:00Z")
		preview, err = previews.PreviewReaction(t.Context(), boundary, FeeReaction, 1)
		require.NoError(t, err)
		require.Equal(t, [2]int64{2, 1}, [2]int64{preview.Due, preview.Later})
		require.Len(t, preview.Requests, 1)
		require.Equal(t, "ChargeFee", preview.Requests[0].EventType)
		require.Contains(t, preview.Requests[0].Data, `"account":"a"`)
		require.Empty(t, preview.Requests[0].Problem)
		stays("", func() string { return charged("a") })
		_, err = previews.PreviewReaction(t.Context(), boundary, strings.Replace(FeeReaction, "row.period", "row.perod", 1), 1)
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)

		// What was previewed can be saved only while its definitions stand.
		require.NoError(t, c.save("$RuleDefined", `{"rule":"other","on":"Other","require":[{"x":true}]}`))
		err = c.adopt(orisun.ReactionDefinedEventType, FeeReaction, preview.Definitions)
		require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(err), "%v", err)
		preview, err = previews.PreviewReaction(t.Context(), boundary, FeeReaction, 0)
		require.NoError(t, err)
		require.NoError(t, c.adopt(orisun.ReactionDefinedEventType, FeeReaction, preview.Definitions))
	})
	blocks := func() string { return fmt.Sprint(len(eventsOf(t, store, boundary, orisun.ReactionBlockedEventType))) }
	t.Run("saves what is due, and goes on past what is refused", func(t *testing.T) {
		becomes("2026-01-31", func() string { return charged("a") })
		becomes("1", blocks)
		require.Empty(t, charged("b")+charged("c"))
		var was struct {
			Reaction, Reason string
			Row              []string
			Request          map[string]string
		}
		require.NoError(t, json.Unmarshal([]byte(eventsOf(t, store, boundary, orisun.ReactionBlockedEventType)[0].Data), &was))
		require.Equal(t, "charge-fees", was.Reaction)
		require.Equal(t, []string{"c"}, was.Row)
		require.Equal(t, "2026-01-31", was.Request["period"])
		require.Contains(t, was.Reason, "the account is not frozen")
		fact := eventsOf(t, store, boundary, "FeeCharged")[0]
		require.Contains(t, strings.ReplaceAll(fact.Metadata, " ", ""), `"$sent_by":{"reaction":"charge-fees"}`)
	})
	t.Run("catches up with time", func(t *testing.T) {
		clock.Set("2026-05-02T00:00:00Z")
		becomes("2026-01-31 2026-02-28 2026-03-31 2026-04-30", func() string { return charged("a") })
		becomes("2026-02-28 2026-03-31 2026-04-30", func() string { return charged("b") })
		require.Len(t, eventsOf(t, store, boundary, "ChargeFee"), 7)
	})
	t.Run("tries a refused request again", func(t *testing.T) {
		must("AccountReleased", `{"account":"c"}`)
		must("$RuleDefined", `{"rule":"other","on":"Other","require":[{"x":{"$equal":[1,1]}}]}`) // tries at once
		becomes("2026-01-31 2026-02-28 2026-03-31 2026-04-30", func() string { return charged("c") })
		require.Equal(t, "1", blocks(), "one report for each request")
	})
	t.Run("keeps what it depends on", func(t *testing.T) {
		refused("$RuleRetired", `{"rule":"charge-fee"}`, "with an id is required")
		refused(orisun.ViewRetiredEventType, `{"view":"fees-to-charge"}`, "is not defined")
	})
	t.Run("stops when retired", func(t *testing.T) {
		must(orisun.ReactionRetiredEventType, `{"reaction":"charge-fees"}`)
		clock.Set("2026-06-02T00:00:00Z")
		stays("11", func() string { return fmt.Sprint(len(eventsOf(t, store, boundary, "ChargeFee"))) })
		must(orisun.ReactionDefinedEventType, FeeReaction)
		becomes("14", func() string { return fmt.Sprint(len(eventsOf(t, store, boundary, "ChargeFee"))) })
	})
	t.Run("without due, at once; and a row that stays is blocked", func(t *testing.T) {
		must("$RuleDefined", `{"rule":"note","on":"SendNote","id":"id"}`)
		must(orisun.ViewDefinedEventType, `{"view":"notes","key":["id"],"on":{"NoteWritten":{"rows":{"id":{"$":"event.id"}},"set":{"text":{"$":"event.text"}}},
		  "SendNote":{"when":{"$not":{"$equal":[{"$":"row.text"},"stuck"]}},"rows":{"id":{"$":"event.id"}},"remove":true}}}`)
		must(orisun.ReactionDefinedEventType, `{"reaction":"send","for":"notes","save":{"__eventType":"SendNote","id":{"$":"row.id"},"text":{"$":"row.text"}}}`)
		must("NoteWritten", `{"id":"n1","text":"hello"}`)
		must("NoteWritten", `{"id":"n2","text":"stuck"}`)
		must("NoteWritten", `{"id":"n3"}`)
		becomes("3", blocks)
		stays("2", func() string { return fmt.Sprint(len(eventsOf(t, store, boundary, "SendNote"))) })
		require.Equal(t, "3", blocks())
		reasons := ""
		for _, event := range eventsOf(t, store, boundary, orisun.ReactionBlockedEventType) {
			reasons += event.Data
		}
		require.Contains(t, reasons, "still asks for the same request")
		require.Contains(t, reasons, `field \"text\"`)
		must("NoteWritten", `{"id":"n3","text":"now"}`)
		becomes("3", func() string { return fmt.Sprint(len(eventsOf(t, store, boundary, "SendNote"))) })
	})
	t.Run("previews a view", func(t *testing.T) {
		definition := `{"view":"months","key":["account"],"on":{"FeeCharged":{"find":{"opened":[{"__eventType":"AccountOpened","account":{"$":"event.account"}}]},
		  "rows":{"account":{"$":"event.account"}},"set":{"charges":{"$add":[{"$default":[{"$":"row.charges"},0]},1]},"first":{"$":"opened.period"}}}}}`
		preview, err := previews.PreviewView(t.Context(), boundary, definition, 2)
		require.NoError(t, err)
		require.Equal(t, int64(3), preview.Count)
		require.Equal(t, []string{`{"account":"a","charges":5,"first":"2026-01-31"}`, `{"account":"b","charges":4,"first":"2026-02-28"}`}, preview.Rows)
		require.Empty(t, preview.Failure)
		require.Equal(t, [][]orisun.BoundaryIndexField{{{JsonKey: "account", ValueType: "text"}, {JsonKey: orisun.EventTypeKey, ValueType: "text"}}}, preview.MissingIndexes)
		_, err = c.read(coreeventstore.ViewRead{Name: "months"}, 0)
		require.Equal(t, statuscode.NotFound, statuscode.CodeOf(err), "nothing was saved")

		preview, err = previews.PreviewView(t.Context(), boundary, strings.Replace(definition, `{"$default":[{"$":"row.charges"},0]}`, `{"$":"row.charges"}`, 1), 2)
		require.NoError(t, err)
		require.Contains(t, preview.Failure, "FeeCharged at position")
		require.Zero(t, preview.Count)
	})
}

func (c *viewClient) adopt(eventType, data string, observed *orisun.ConsistencyObservation) error {
	var fields map[string]any
	require.NoError(c.t, json.Unmarshal([]byte(data), &fields))
	_, err := c.store.SaveEventsV2(c.t.Context(), []orisun.EventWithMapTags{{EventType: eventType, Data: fields}}, c.boundary, []*orisun.ConsistencyObservation{observed})
	return err
}

// OpenFeeAccounts defines the fees and their reaction, and opens accounts whose
// first month is January 2026.
func OpenFeeAccounts(t *testing.T, store *orisun.OrisunServer, boundary string, accounts int) {
	t.Helper()
	c := &viewClient{t: t, store: store, boundary: boundary}
	for _, field := range []string{"account", "charge"} {
		require.NoError(t, c.save(orisun.IndexDefinedEventType, fmt.Sprintf(`{"index":"by_%s","fields":[{"key":%q,"type":"text"},{"key":"__eventType","type":"text"}]}`, field, field)))
	}
	for _, definition := range FeeDefinitions {
		require.NoError(t, c.save(definition[0], definition[1]))
	}
	for i := range accounts {
		require.NoError(t, c.save("OpenAccount", fmt.Sprintf(`{"account":"a%d","period":"2026-01-31"}`, i)))
	}
	require.NoError(t, c.save(orisun.ReactionDefinedEventType, FeeReaction))
}

// CountFees returns the number of charges.
func CountFees(ctx context.Context, store *orisun.OrisunServer, boundary string) (charges int, err error) {
	err = feesOf(ctx, store, boundary, func(string, string) { charges++ })
	return charges, err
}

func feesOf(ctx context.Context, store *orisun.OrisunServer, boundary string, visit func(account, period string)) error {
	return store.Query(ctx, coreeventstore.QueryRequest{Boundary: boundary, Query: coreeventstore.Query{Criteria: []coreeventstore.Criterion{where(orisun.EventTypeKey, "", "FeeCharged")}}},
		func(_ context.Context, response coreeventstore.QueryResponse) error {
			if response.Event == nil {
				return nil
			}
			var fact struct{ Account, Period string }
			err := json.Unmarshal([]byte(response.Event.Data), &fact)
			visit(fact.Account, fact.Period)
			return err
		})
}

// RequireEveryFeeOnce checks that each account paid for each month once, and
// that nothing was refused on the way.
func RequireEveryFeeOnce(t *testing.T, store *orisun.OrisunServer, boundary string, accounts, months int) {
	t.Helper()
	periods := make(map[string][]string)
	require.NoError(t, feesOf(t.Context(), store, boundary, func(account, period string) { periods[account] = append(periods[account], period) }))
	var want []string
	for month := range months {
		want = append(want, time.Date(2026, time.Month(month+2), 0, 0, 0, 0, 0, time.UTC).Format(time.DateOnly))
	}
	require.Len(t, periods, accounts)
	for account, got := range periods {
		require.Equal(t, want, got, account)
	}
	require.Empty(t, eventsOf(t, store, boundary, orisun.ReactionBlockedEventType))
}
