package storagecontract

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

// viewClient reads and writes one boundary of a store that keeps views.
type viewClient struct {
	t        *testing.T
	store    *orisun.OrisunServer
	boundary string
	last     coreeventstore.Position
}

func (c *viewClient) save(eventType, data string) error {
	var fields map[string]any
	require.NoError(c.t, json.Unmarshal([]byte(data), &fields))
	saved, err := c.store.SaveEventsV2(c.t.Context(), []orisun.EventWithMapTags{{EventType: eventType, Data: fields}}, c.boundary, nil)
	if err == nil {
		c.last = coreeventstore.Position{CommitPosition: saved.CommitPosition, PreparePosition: saved.PreparePosition}
	}
	return err
}

type viewAnswer struct {
	rows    []map[string]any
	cursors []string
	totals  []coreeventstore.ViewTotalResult
}

// read waits until the view has every event that this client saved.
func (c *viewClient) read(view coreeventstore.ViewRead, limit uint32, criteria ...coreeventstore.Criterion) (viewAnswer, error) {
	var answer viewAnswer
	if c.last != (coreeventstore.Position{}) {
		view.Reached = &c.last
	}
	ctx, cancel := context.WithTimeout(c.t.Context(), 20*time.Second)
	defer cancel()
	err := c.store.Query(ctx, coreeventstore.QueryRequest{Boundary: c.boundary, View: &view, Limit: limit, Query: coreeventstore.Query{Criteria: criteria}},
		func(_ context.Context, response coreeventstore.QueryResponse) error {
			switch {
			case response.Row != nil:
				var row map[string]any
				require.NoError(c.t, json.Unmarshal([]byte(response.Row.Data), &row))
				answer.rows, answer.cursors = append(answer.rows, row), append(answer.cursors, response.Row.Cursor)
			case response.Total != nil:
				answer.totals = append(answer.totals, *response.Total)
			}
			return nil
		})
	return answer, err
}

func (a viewAnswer) list(field string) string {
	values := make([]string, len(a.rows))
	for i, row := range a.rows {
		values[i] = fmt.Sprint(row[field])
	}
	return strings.Join(values, " ")
}

func where(pairs ...string) coreeventstore.Criterion {
	var c coreeventstore.Criterion
	for i := 0; i < len(pairs); i += 3 {
		c.Tags = append(c.Tags, coreeventstore.Tag{Key: pairs[i], Operator: pairs[i+1], Value: pairs[i+2]})
	}
	return c
}

// Views checks what every storage must do for package views. The boundary must
// be empty.
func Views(t *testing.T, store *orisun.OrisunServer, boundary string) {
	c := &viewClient{t: t, store: store, boundary: boundary}
	must := func(eventType, data string) {
		t.Helper()
		require.NoError(t, c.save(eventType, data))
	}
	_, err := c.read(coreeventstore.ViewRead{Name: "accounts"}, 0)
	require.Equal(t, statuscode.NotFound, statuscode.CodeOf(err), "%v", err)

	must("CustomerRegistered", `{"customer":"c1","name":"Ada"}`)
	must("AccountOpened", `{"account":"a1","customer":"c1","currency":"NGN"}`)
	must("$FunctionDefined", `{"function":"size","of":["n"],"is":{"$if":[{"$less_than":[{"$":"n"},100]},"small","large"]}}`)
	definition := `{"view":"accounts","key":["account"],"indexes":[["customer"],["balance"]],"derive":{"size":{"$call":["size",{"$":"row.balance"}]}},"on":{
	  "AccountOpened":{"find":{"customer":[{"__eventType":["CustomerRegistered","CustomerRenamed"],"customer":{"$":"event.customer"}}]},
	    "rows":{"account":{"$":"event.account"}},"set":{"customer":{"$":"event.customer"},"name":{"$":"customer.name"},"currency":{"$":"event.currency"},"balance":0}},
	  "CustomerRenamed":{"rows":{"customer":{"$":"event.customer"}},"set":{"name":{"$":"event.name"}}},
	  "Posted":{"rows":{"account":{"$":"event.account"}},"set":{"balance":{"$add":[{"$":"row.balance"},{"$":"event.amount"}]},"at":{"$":"event.__dateCreated"}}},
	  "AccountClosed":{"rows":{"account":{"$":"event.account"}},"remove":true}}}`
	must(orisun.ViewDefinedEventType, definition)

	t.Run("starts with history and follows", func(t *testing.T) {
		answer, err := c.read(coreeventstore.ViewRead{Name: "accounts"}, 0)
		require.NoError(t, err)
		require.Equal(t, []map[string]any{{"account": "a1", "customer": "c1", "name": "Ada", "currency": "NGN", "balance": 0.0, "size": "small"}}, answer.rows)
		for i := 2; i <= 6; i++ {
			must("AccountOpened", fmt.Sprintf(`{"account":"a%d","customer":"c%d","currency":"%s"}`, i, i%2+1, []string{"NGN", "USD"}[i%2]))
		}
		for i, amount := range []int{5, 500, 20, 9, 100, 20} {
			must("Posted", fmt.Sprintf(`{"account":"a%d","amount":%d}`, i+1, amount))
		}
		must("CustomerRenamed", `{"customer":"c1","name":"Grace"}`)
		must("AccountClosed", `{"account":"a5"}`)
		answer, err = c.read(coreeventstore.ViewRead{Name: "accounts", OrderBy: []coreeventstore.ViewOrder{{Field: "balance"}}}, 0)
		require.NoError(t, err)
		require.Equal(t, "a1 a4 a3 a6 a2", answer.list("account"), "numbers sort by value, and equal ones by key")
		require.Equal(t, "Grace Grace <nil> Grace Grace", answer.list("name"))
		require.Equal(t, "small small small small large", answer.list("size"))
	})
	t.Run("filters, pages both ways, and adds up", func(t *testing.T) {
		answer, err := c.read(coreeventstore.ViewRead{Name: "accounts"}, 0, where("balance", "gte", "9", "balance", "lt", "21"), where("account", "", "a2"))
		require.NoError(t, err)
		require.Equal(t, "a2 a3 a4 a6", answer.list("account"))
		answer, err = c.read(coreeventstore.ViewRead{Name: "accounts"}, 0, where("name", "ne", "Ada"))
		require.NoError(t, err)
		require.Equal(t, "a1 a2 a4 a6", answer.list("account"), "a missing field meets no condition")

		up, down := []coreeventstore.ViewOrder{{Field: "balance"}}, []coreeventstore.ViewOrder{{Field: "balance", Descending: true}}
		first, err := c.read(coreeventstore.ViewRead{Name: "accounts", OrderBy: up}, 2)
		require.NoError(t, err)
		require.Equal(t, "a1 a4", first.list("account"))
		second, err := c.read(coreeventstore.ViewRead{Name: "accounts", OrderBy: up, AfterRow: first.cursors[1], Totals: []coreeventstore.ViewTotal{
			{}, {Query: coreeventstore.Query{Criteria: []coreeventstore.Criterion{where("size", "eq", "small")}}, Sum: "balance", By: "currency"}, {Sum: "balance"},
		}}, 2)
		require.NoError(t, err)
		require.Equal(t, "a3 a6", second.list("account"))
		require.Equal(t, []coreeventstore.ViewTotalResult{
			{Total: 0, Count: 5},
			{Total: 1, By: "NGN", Count: 3, Sum: "34"}, {Total: 1, By: "USD", Count: 1, Sum: "20"},
			{Total: 2, Count: 5, Sum: "554"},
		}, second.totals)
		back, err := c.read(coreeventstore.ViewRead{Name: "accounts", OrderBy: down, AfterRow: second.cursors[0]}, 2)
		require.NoError(t, err)
		require.Equal(t, "a4 a1", back.list("account"))
		none, err := c.read(coreeventstore.ViewRead{Name: "accounts", Totals: []coreeventstore.ViewTotal{{Sum: "balance"}}}, 0, where("account", "", "x"))
		require.NoError(t, err)
		require.Equal(t, []coreeventstore.ViewTotalResult{{Count: 0, Sum: "0"}}, none.totals)
	})
	t.Run("refuses reads that make no sense", func(t *testing.T) {
		for name, request := range map[string]coreeventstore.QueryRequest{
			"follow":   {Follow: true},
			"latest":   {LatestPerCriterion: true},
			"position": {AfterPosition: &coreeventstore.Position{}},
			"cursor":   {View: &coreeventstore.ViewRead{AfterRow: `{"by":["x"],"at":["a","b"]}`}},
			"operator": {Query: coreeventstore.Query{Criteria: []coreeventstore.Criterion{where("a", "like", "b")}}},
			"field":    {View: &coreeventstore.ViewRead{OrderBy: []coreeventstore.ViewOrder{{Field: `a"b`}}}},
		} {
			if request.Boundary = boundary; request.View == nil {
				request.View = &coreeventstore.ViewRead{}
			}
			request.View.Name = "accounts"
			err := store.Query(t.Context(), request, func(context.Context, coreeventstore.QueryResponse) error { return nil })
			require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(err), "%s: %v", name, err)
		}
	})
	t.Run("keeps its functions", func(t *testing.T) {
		must("$FunctionDefined", `{"function":"size","of":["n"],"is":{"$if":[{"$less_than":[{"$":"n"},1]},"tiny","not tiny"]}}`)
		must("Posted", `{"account":"a1","amount":1}`)
		answer, err := c.read(coreeventstore.ViewRead{Name: "accounts"}, 1)
		require.NoError(t, err)
		require.Equal(t, "small", answer.list("size"))
	})
	t.Run("a new definition replaces the old one when it is ready", func(t *testing.T) {
		old := definitionPosition(t, store, boundary)
		must(orisun.ViewDefinedEventType, definition)
		require.Eventually(t, func() bool {
			answer, err := c.read(coreeventstore.ViewRead{Name: "accounts", OrderBy: []coreeventstore.ViewOrder{{Field: "account"}}}, 0)
			require.NoError(t, err, "one of them can be read at all times")
			require.Len(t, answer.rows, 5)
			return answer.list("size") == "not tiny not tiny not tiny not tiny not tiny"
		}, 15*time.Second, 5*time.Millisecond)
		require.Eventually(t, func() bool { return definitionPosition(t, store, boundary) != old }, 15*time.Second, 10*time.Millisecond, "$ViewReady tells of it")
	})
	t.Run("a new definition takes no reader back in time", func(t *testing.T) {
		saving, stop := context.WithCancel(t.Context())
		stopped := make(chan error, 1)
		go func() {
			for saving.Err() == nil {
				posted := orisun.EventWithMapTags{EventType: "Posted", Data: map[string]any{"account": "a1", "amount": 0}}
				if _, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{posted, posted, posted, posted}, boundary, nil); err != nil {
					stopped <- err
					return
				}
				time.Sleep(time.Millisecond) // a view in memory is slower than an endless writer
			}
			stopped <- nil
		}()
		seen, builds := coreeventstore.Position{}, 0
		ready := func() int { return len(eventsOf(t, store, boundary, orisun.ViewReadyEventType)) }
		for builds < 6 {
			before := ready()
			must(orisun.ViewDefinedEventType, definition)
			for builds++; ready() == before; {
				require.NoError(t, store.Query(t.Context(), coreeventstore.QueryRequest{Boundary: boundary, View: &coreeventstore.ViewRead{Name: "accounts"}, Limit: 1},
					func(_ context.Context, response coreeventstore.QueryResponse) error {
						if at := response.ContextPosition; at != nil {
							require.GreaterOrEqual(t, at.PreparePosition, seen.PreparePosition)
							seen = *at
						}
						return nil
					}))
			}
		}
		stop()
		require.NoError(t, <-stopped)
	})
	t.Run("an event that cannot be applied stops a view and no saves", func(t *testing.T) {
		must("Posted", `{"account":"unknown","amount":1}`)
		must("Posted", `{"account":"a1","amount":1}`)
		_, err := c.read(coreeventstore.ViewRead{Name: "accounts"}, 0)
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		require.ErrorContains(t, err, "there is no row yet")
		require.Eventually(t, func() bool { return len(eventsOf(t, store, boundary, orisun.ViewFailedEventType)) == 1 }, 15*time.Second, 10*time.Millisecond)
		must(orisun.ViewDefinedEventType, strings.Replace(definition, `"Posted":{`, `"Posted":{"when":{"$equal":[{"$":"row.account"},{"$":"event.account"}]},`, 1))
		answer, err := c.read(coreeventstore.ViewRead{Name: "accounts"}, 0) // waits for the new definition
		require.NoError(t, err)
		require.Len(t, answer.rows, 5)
	})
	t.Run("retires", func(t *testing.T) {
		must(orisun.ViewRetiredEventType, `{"view":"accounts"}`)
		require.Eventually(t, func() bool {
			_, err := c.read(coreeventstore.ViewRead{Name: "accounts"}, 0)
			return statuscode.CodeOf(err) == statuscode.NotFound
		}, 15*time.Second, 10*time.Millisecond)
	})
	t.Run("agrees with a model", func(t *testing.T) { viewModel(t, c) })
}

func eventsOf(t *testing.T, store *orisun.OrisunServer, boundary, eventType string) []orisun.ReadEvent {
	t.Helper()
	batch, err := store.GetEvents(t.Context(), &orisun.GetEventsRequest{Boundary: boundary, Count: 10000, Direction: orisun.Direction_ASC,
		Query: &orisun.Query{Criteria: []*orisun.Criterion{{Tags: []*orisun.Tag{{Key: orisun.EventTypeKey, Value: eventType}}}}}})
	require.NoError(t, err)
	return batch
}

func definitionPosition(t *testing.T, store *orisun.OrisunServer, boundary string) (position string) {
	t.Helper()
	require.Eventually(t, func() bool {
		ready := eventsOf(t, store, boundary, orisun.ViewReadyEventType)
		if len(ready) > 0 {
			position = ready[len(ready)-1].Data
		}
		return len(ready) > 0
	}, 15*time.Second, 10*time.Millisecond)
	return position
}

// viewModel compares reads with a filter and a sort in Go over random rows.
func viewModel(t *testing.T, c *viewClient) {
	const seed = 7
	r := rand.New(rand.NewPCG(seed, seed))
	require.NoError(t, c.save(orisun.ViewDefinedEventType, `{"view":"model","key":["id"],"indexes":[["group","n"],["n"]],"on":{"Set":{"rows":{"id":{"$":"event.id"}},"set":{"group":{"$":"event.group"},"n":{"$":"event.n"}}}}}`))
	rows := make(map[string]map[string]any)
	for range 150 {
		id := fmt.Sprintf("r%02d", r.IntN(60))
		row := map[string]any{"id": id}
		if r.IntN(5) > 0 {
			row["group"] = string(rune('x' + r.IntN(3)))
		}
		if r.IntN(5) > 0 {
			row["n"] = float64(r.IntN(30) - 10)
		}
		data, err := json.Marshal(row)
		require.NoError(t, err)
		require.NoError(t, c.save("Set", string(data)))
		rows[id] = row
	}
	compareField := func(field string, a, b map[string]any) int {
		x, hasX := a[field]
		y, hasY := b[field]
		switch {
		case !hasX && !hasY:
			return 0
		case !hasX:
			return -1
		case !hasY:
			return 1
		}
		if field == "n" {
			return int(x.(float64) - y.(float64))
		}
		return strings.Compare(x.(string), y.(string))
	}
	for range 150 {
		var criteria []coreeventstore.Criterion
		var keep []func(map[string]any) bool
		for range r.IntN(3) {
			n, group := float64(r.IntN(30)-10), string(rune('x'+r.IntN(3)))
			operator := []string{"eq", "ne", "lt", "lte", "gt", "gte"}[r.IntN(6)]
			criteria = append(criteria, where("n", operator, fmt.Sprint(int(n)), "group", "", group))
			keep = append(keep, func(row map[string]any) bool {
				v, ok := row["n"].(float64)
				return ok && row["group"] == group && map[string]bool{"eq": v == n, "ne": v != n, "lt": v < n, "lte": v <= n, "gt": v > n, "gte": v >= n}[operator]
			})
		}
		var order []coreeventstore.ViewOrder
		for _, field := range [][]string{{}, {"n"}, {"group", "n"}, {"group"}}[r.IntN(4)] {
			order = append(order, coreeventstore.ViewOrder{Field: field, Descending: r.IntN(2) == 0})
		}
		var want []map[string]any
		for _, row := range slices.Collect(maps.Values(rows)) {
			if len(keep) == 0 || slices.ContainsFunc(keep, func(k func(map[string]any) bool) bool { return k(row) }) {
				want = append(want, row)
			}
		}
		slices.SortFunc(want, func(a, b map[string]any) int {
			for _, o := range order {
				if c := compareField(o.Field, a, b); c != 0 {
					if o.Descending {
						return -c
					}
					return c
				}
			}
			c := compareField("id", a, b)
			if len(order) > 0 && order[len(order)-1].Descending {
				return -c
			}
			return c
		})
		var got []map[string]any
		read := coreeventstore.ViewRead{Name: "model", OrderBy: order}
		limit := uint32(1 + r.IntN(20))
		for {
			page, err := c.read(read, limit, criteria...)
			require.NoError(t, err)
			got = append(got, page.rows...)
			if len(page.rows) < int(limit) {
				break
			}
			read.AfterRow = page.cursors[len(page.cursors)-1]
		}
		require.Equal(t, want, got, "seed %d, order %v, criteria %v", seed, order, criteria)
	}
}
