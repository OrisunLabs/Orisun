package sqlite

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

const courseLookup = `"course":[{"__eventType":"CourseOpened","course":{"$event":"course"}},
  {"__eventType":"Enrolled","course":{"$event":"course"}},{"__eventType":"Unenrolled","course":{"$event":"course"}}]`
const studentLookup = `"student":[{"__eventType":"Enrolled","course":{"$event":"course"},"student":{"$event":"student"}},
  {"__eventType":"Unenrolled","course":{"$event":"course"},"student":{"$event":"student"}}]`

const enrollRule = `{"rule":"enroll","on":"Enrolled","latest":{` + courseLookup + `,` + studentLookup + `},
 "compute":{"capacity":{"$latest":"course.capacity"},"taken":{"$add":[{"$latest":"course.taken"},1]}},
 "require":[{"$not":{"$equal":[{"$latest":"student.__eventType"},"Enrolled"]}},{"$at_most":[{"$event":"taken"},{"$event":"capacity"}]}]}`

const unenrollRule = `{"rule":"unenroll","on":"Unenrolled","latest":{` + courseLookup + `,` + studentLookup + `},
 "compute":{"capacity":{"$latest":"course.capacity"},"taken":{"$subtract":[{"$latest":"course.taken"},1]}},
 "require":[{"$equal":[{"$latest":"student.__eventType"},"Enrolled"]}]}`

func enrolls(eventType, course, student string) eventstore.PreparedEvent {
	return ruleEvent(eventType, fmt.Sprintf(`{"course":%q,"student":%q}`, course, student))
}

func opened(course string, capacity int) eventstore.PreparedEvent {
	return ruleEvent("CourseOpened", fmt.Sprintf(`{"course":%q,"capacity":%d,"taken":0}`, course, capacity))
}

// checkTotals recounts every course from its enrollments and compares each
// event's computed total.
func (h ruleHarness) checkTotals() map[string]int {
	h.Helper()
	conn, err := h.pool.Read.Take(h.Context())
	require.NoError(h, err)
	defer h.pool.Read.Put(conn)
	totals := map[string]int{}
	require.NoError(h, sqlitex.Execute(conn, "SELECT event_type, data FROM orisun_es_event WHERE event_type NOT LIKE '$%' ORDER BY global_id", &sqlitex.ExecOptions{
		ResultFunc: func(stmt *sqlite.Stmt) error {
			var data struct {
				Course          string
				Capacity, Taken int
			}
			if err := json.Unmarshal([]byte(stmt.ColumnText(1)), &data); err != nil {
				return err
			}
			switch stmt.ColumnText(0) {
			case "Enrolled":
				totals[data.Course]++
			case "Unenrolled":
				totals[data.Course]--
			}
			require.Equal(h, totals[data.Course], data.Taken)
			require.LessOrEqual(h, data.Taken, data.Capacity)
			return nil
		},
	}))
	return totals
}

func TestComputedFieldsWithinSaveAndFlush(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(defineRule(enrollRule), defineRule(unenrollRule))
	h.accept(opened("go", 2))
	h.accept(enrolls("Enrolled", "go", "a"), enrolls("Unenrolled", "go", "a"), enrolls("Enrolled", "go", "b"))
	errs, err := h.flush(
		// Rejected as a whole, so its first enrollment takes no seat.
		eventstore.PreparedEventBatch{enrolls("Enrolled", "go", "c"), enrolls("Enrolled", "go", "b")},
		eventstore.PreparedEventBatch{enrolls("Enrolled", "go", "d")},
		eventstore.PreparedEventBatch{enrolls("Enrolled", "go", "e")},
		eventstore.PreparedEventBatch{enrolls("Unenrolled", "go", "b")},
		eventstore.PreparedEventBatch{enrolls("Enrolled", "go", "e")},
	)
	require.NoError(t, err)
	for i, rejected := range []bool{true, false, true, false, false} {
		if rejected {
			require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(errs[i]), "%d: %v", i, errs[i])
		} else {
			require.NoError(t, errs[i], i)
		}
	}
	require.Equal(t, map[string]int{"go": 2}, h.checkTotals())

	h.pool.activeRules = nil // the state of a newly opened boundary
	require.Error(t, h.save(enrolls("Enrolled", "go", "f")))

	// History satisfies the rule that wrote it.
	result := h.dryRun(enrollRule, 10)
	require.Equal(t, 4, result.Evaluated)
	require.Empty(t, result.Violations)
	require.Empty(t, result.UnseenFields)
}

func TestRaceForLastSeats(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(defineRule(enrollRule))
	h.accept(opened("go", 5))
	var wg sync.WaitGroup
	results := make(chan error, 64)
	for i := range cap(results) {
		wg.Go(func() { results <- h.save(enrolls("Enrolled", "go", fmt.Sprint(i))) })
	}
	wg.Wait()
	close(results)
	accepted := 0
	for err := range results {
		if err == nil {
			accepted++
		} else {
			require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		}
	}
	require.Equal(t, 5, accepted)
	require.Equal(t, map[string]int{"go": 5}, h.checkTotals())
}

// Saves in groups must have the outcomes of plain counting.
func TestEnrollmentMatchesModel(t *testing.T) {
	h := newRuleHarness(t)
	rng := rand.New(rand.NewSource(20261231))
	h.accept(defineRule(enrollRule), defineRule(unenrollRule))
	const capacity = 3
	h.accept(opened("a", capacity), opened("b", capacity))
	enrolled := map[string]map[string]bool{"a": {}, "b": {}}
	outcomes := map[bool]int{}
	for range 80 {
		var saves []eventstore.PreparedEventBatch
		var want []bool
		for range 1 + rng.Intn(10) {
			next := map[string]map[string]bool{"a": {}, "b": {}}
			for course, students := range enrolled {
				for student := range students {
					next[course][student] = true
				}
			}
			var events eventstore.PreparedEventBatch
			ok := true
			for range 1 + rng.Intn(3) {
				course, student := string(rune('a'+rng.Intn(2))), string(rune('p'+rng.Intn(6)))
				if rng.Intn(2) == 0 {
					events = append(events, enrolls("Enrolled", course, student))
					ok = ok && !next[course][student] && len(next[course]) < capacity
					next[course][student] = true
				} else {
					events = append(events, enrolls("Unenrolled", course, student))
					ok = ok && next[course][student]
					delete(next[course], student)
				}
			}
			saves, want = append(saves, events), append(want, ok)
			outcomes[ok]++
			if ok {
				enrolled = next
			}
		}
		errs, err := h.flush(saves...)
		require.NoError(t, err)
		for i, ok := range want {
			require.Equal(t, ok, errs[i] == nil, "%v", errs[i])
		}
	}
	require.Greater(t, min(outcomes[true], outcomes[false]), 50)
	totals := h.checkTotals()
	for course, students := range enrolled {
		require.Equal(t, len(students), totals[course])
	}
}

func BenchmarkSqlite_EnrollRule(b *testing.B) {
	const batch, courses = 128, 50
	saver, _, admin, teardown := setupBenchmarkPools(b)
	defer teardown()
	require.NoError(b, admin.CreateBoundaryIndex(b.Context(), benchBoundary, "course", textFields("course", "__eventType"), nil, "AND"))
	require.NoError(b, admin.CreateBoundaryIndex(b.Context(), benchBoundary, "student", textFields("student", "course", "__eventType"), nil, "AND"))
	flush := func(events []eventstore.PreparedEvent) {
		live := make([]preparedSQLiteSave, len(events))
		for i, event := range events {
			var err error
			live[i], err = prepareSQLiteSave(b.Context(), eventstore.PreparedEventBatch{event}, nil)
			require.NoError(b, err)
		}
		outcomes, err := saver.executeBatch(b.Context(), benchBoundary, live)
		require.NoError(b, err)
		for _, outcome := range outcomes {
			require.NoError(b, outcome.err)
		}
	}
	first := []eventstore.PreparedEvent{ruleEvent(rules.DefinedEventType, enrollRule)}
	for i := range courses {
		first = append(first, opened(fmt.Sprint(i), 1<<40))
	}
	flush(first)
	next := 0
	enroll := func(n int) {
		events := make([]eventstore.PreparedEvent, n)
		for i := range events {
			events[i] = enrolls("Enrolled", fmt.Sprint(next%courses), fmt.Sprintf("s%d", next))
			next++
		}
		flush(events)
	}
	enroll(10_000)
	b.ResetTimer()
	for range b.N {
		enroll(batch)
	}
	b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*batch), "us/save")
}
