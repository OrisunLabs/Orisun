package postgres

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/stretchr/testify/require"
)

// incompressible is text that no compression makes small enough for an index.
func incompressible(size int) string {
	rng, text := rand.New(rand.NewSource(1)), make([]byte, size)
	for i := range text {
		text[i] = byte('0' + rng.Intn(75))
		if text[i] == '\\' {
			text[i] = 'x'
		}
	}
	return string(text)
}

// Saves that pass every check in Go, but that JSONB or an index refuses.
func refusedSaves() map[string]orisun.PreparedEvent {
	metadata := ruleTestEvent("Note", `{}`)
	metadata.MetadataJSON = `{"a":"\u0000"}`
	return map[string]orisun.PreparedEvent{
		"NUL":           ruleTestEvent("Note", `{"a":"\u0000"}`),
		"NUL in a key":  ruleTestEvent("Note", `{"a\u0000":1}`),
		"NUL metadata":  metadata,
		"NUL type":      ruleTestEvent("Note\x00", `{}`),
		"surrogate":     ruleTestEvent("Note", `{"a":"\ud800"}`),
		"invalid UTF-8": ruleTestEvent("Note", "{\"a\":\"\xff\"}"),
		"large number":  ruleTestEvent("Note", `{"a":1e200000}`),
		"small number":  ruleTestEvent("Note", `{"a":1e-20000}`),
		"indexed size":  ruleTestEvent("Note", `{"big":"`+incompressible(9000)+`"}`),
		"indexed type":  ruleTestEvent("Note", `{"amount":"ten"}`),
	}
}

func addRefusingIndexes(t *testing.T, saver *PostgresSaveEvents) {
	t.Helper()
	_, err := saver.db.Exec(`CREATE INDEX big ON public.test_boundary_orisun_es_event ((data ->> 'big'));
		CREATE INDEX amount ON public.test_boundary_orisun_es_event (((data ->> 'amount')::numeric))`)
	require.NoError(t, err)
}

func TestPostgresRefusedDataFailsAlone(t *testing.T) {
	_, saver, _ := newExecutionTest(t)
	addRefusingIndexes(t, saver)
	for _, ruled := range []bool{false, true} {
		if ruled {
			require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType, usernameRule)))
		}
		for name, refused := range refusedSaves() {
			t.Run(fmt.Sprintf("%s/ruled=%v", name, ruled), func(t *testing.T) {
				before, after := registered(fmt.Sprint("before", name, ruled)), registered(fmt.Sprint("after", name, ruled))
				// The refused save is atomic: its valid event is not stored either.
				errs := flushSaves(t, saver, orisun.PreparedEventBatch{before}, orisun.PreparedEventBatch{ruleTestEvent("Partial", `{}`), refused}, orisun.PreparedEventBatch{after})
				require.NoError(t, errs[0])
				require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(errs[1]), "%v", errs[1])
				require.NoError(t, errs[2])
				require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(saver.saveRuleTest(t, refused)))
			})
		}
	}
	var partial int
	require.NoError(t, saver.db.QueryRow(`SELECT count(*) FROM public.test_boundary_orisun_es_event WHERE event_type = 'Partial'`).Scan(&partial))
	require.Zero(t, partial)
}

// Splitting a group must not show: outcomes, positions, and stored events are
// those of the same saves made one at a time.
func TestPostgresRefusedDataMatchesSingleSaves(t *testing.T) {
	_, grouped, _ := newExecutionTest(t)
	_, single, _ := newExecutionTest(t)
	addRefusingIndexes(t, grouped)
	addRefusingIndexes(t, single)
	var refused []orisun.PreparedEvent
	for _, event := range refusedSaves() {
		refused = append(refused, event)
	}
	rng := rand.New(rand.NewSource(20270101))
	counts := map[statuscode.Code]int{}
	for flush := range 40 {
		var requests []*postgresTestRequest
		badOneIn := []int{2, 10, 40}[flush%3]
		for range 1 + rng.Intn(40) {
			request := &postgresTestRequest{ctx: t.Context()}
			name := fmt.Sprint(rng.Intn(8))
			for range 1 + rng.Intn(3) {
				request.events = append(request.events, []orisun.PreparedEvent{registered(name), deregistered(name), ruleTestEvent("Note", `{}`)}[rng.Intn(3)])
			}
			switch rng.Intn(20) {
			case 0:
				request.events = append(request.events, ruleTestEvent(rules.DefinedEventType, usernameRule))
			case 1:
				request.events = append(request.events, ruleTestEvent(rules.RetiredEventType, retireUsernameRule))
			case 2, 3, 4:
				// Holds only while the name is unused, so it depends on earlier
				// saves of the same group.
				request.consistency = []orisun.ConsistencyCheck{{
					Criteria: []orisun.ReadCriterion{{Tags: []orisun.ReadTag{{Key: "username", Value: name + strings.Repeat("x", rng.Intn(2))}}}},
					Position: orisun.NotExistsPosition(),
				}}
			}
			// A save with two faults may report either, so these do not mix.
			if request.consistency == nil && rng.Intn(badOneIn) == 0 {
				request.events = append(request.events, refused[rng.Intn(len(refused))])
			}
			requests = append(requests, request)
		}
		got, err := grouped.executeTestBatch(t.Context(), "test_boundary", requests)
		require.NoError(t, err)
		for i, request := range requests {
			want, err := single.executeTestBatch(t.Context(), "test_boundary", []*postgresTestRequest{request})
			require.NoError(t, err)
			code := statuscode.CodeOf(want[0].err)
			counts[code]++
			require.Equal(t, code, statuscode.CodeOf(got[i].err), "flush %d save %d: want %v, got %v", flush, i, want[0].err, got[i].err)
			if code == statuscode.OK {
				require.Equal(t, want[0].transactionID, got[i].transactionID)
				require.Equal(t, want[0].globalID, got[i].globalID)
			}
		}
	}
	for _, code := range []statuscode.Code{statuscode.OK, statuscode.InvalidArgument, statuscode.AlreadyExists, statuscode.FailedPrecondition} {
		require.Greater(t, counts[code], 10, "%v", counts)
	}
	const contents = `SELECT jsonb_agg(jsonb_build_array(transaction_id, global_id, event_type, data) ORDER BY global_id)::text FROM public.test_boundary_orisun_es_event`
	var one, other string
	require.NoError(t, grouped.db.QueryRow(contents).Scan(&one))
	require.NoError(t, single.db.QueryRow(contents).Scan(&other))
	require.JSONEq(t, other, one)
}
