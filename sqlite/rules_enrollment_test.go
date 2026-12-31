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

const enrollmentLookups = `"course":[{"__eventType":["CourseOpened","Enrolled","Unenrolled"],"course":{"$":"event.course"}}],
  "student":[{"__eventType":["Enrolled","Unenrolled"],"course":{"$":"event.course"},"student":{"$":"event.student"}}]`

// The caller states the running total. The rules check it, so the total is right
// whoever writes it.
const enrollRule = `{"rule":"enroll","on":"Enrolled","find":{` + enrollmentLookups + `},
 "require":{"not enrolled yet":{"$not":{"$equal":[{"$":"student.__eventType"},"Enrolled"]}},"a seat is free":{"$less_than":[{"$":"course.taken"},{"$":"course.capacity"}]},
 "capacity stays":{"$equal":[{"$":"event.capacity"},{"$":"course.capacity"}]},"total is right":{"$equal":[{"$":"event.taken"},{"$add":[{"$":"course.taken"},1]}]}}}`

const unenrollRule = `{"rule":"unenroll","on":"Unenrolled","find":{` + enrollmentLookups + `},
 "require":{"enrolled":{"$equal":[{"$":"student.__eventType"},"Enrolled"]},
 "capacity stays":{"$equal":[{"$":"event.capacity"},{"$":"course.capacity"}]},"total is right":{"$equal":[{"$":"event.taken"},{"$subtract":[{"$":"course.taken"},1]}]}}}`

func enrolls(eventType, course, student string, capacity, taken int) eventstore.PreparedEvent {
	return ruleEvent(eventType, fmt.Sprintf(`{"course":%q,"student":%q,"capacity":%d,"taken":%d}`, course, student, capacity, taken))
}

func opened(course string, capacity int) eventstore.PreparedEvent {
	return ruleEvent("CourseOpened", fmt.Sprintf(`{"course":%q,"capacity":%d,"taken":0}`, course, capacity))
}

// checkTotals recounts every course from its enrollments and compares each
// recorded total.
func (h ruleHarness) checkTotals() map[string]int {
	h.Helper()
	conn, err := h.pool.Read.Take(h.Context())
	require.NoError(h, err)
	defer h.pool.Read.Put(conn)
	totals := map[string]int{}
	require.NoError(h, sqlitex.Execute(conn, "SELECT event_type, data FROM orisun_es_event WHERE event_type IN ('CourseOpened', 'Enrolled', 'Unenrolled') ORDER BY global_id", &sqlitex.ExecOptions{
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

func TestTotalsWithinSaveAndFlush(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(defineRule(enrollRule), defineRule(unenrollRule))
	h.accept(opened("go", 2))
	h.accept(enrolls("Enrolled", "go", "a", 2, 1), enrolls("Unenrolled", "go", "a", 2, 0), enrolls("Enrolled", "go", "b", 2, 1))
	errs, err := h.flush(
		// Rejected as a whole, so its first enrollment takes no seat.
		eventstore.PreparedEventBatch{enrolls("Enrolled", "go", "c", 2, 2), enrolls("Enrolled", "go", "b", 2, 3)},
		eventstore.PreparedEventBatch{enrolls("Enrolled", "go", "d", 2, 2)},
		eventstore.PreparedEventBatch{enrolls("Enrolled", "go", "e", 2, 3)},
		eventstore.PreparedEventBatch{enrolls("Unenrolled", "go", "b", 2, 1)},
		eventstore.PreparedEventBatch{enrolls("Enrolled", "go", "e", 2, 2)},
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
	h.rejected(h.save(enrolls("Enrolled", "go", "f", 2, 3)), "a seat is free")

	// History satisfies the rule that guarded it.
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
		wg.Go(func() {
			// Without an observation, only the rule stands between the callers.
			var err error
			for taken := range 6 {
				if err = h.save(enrolls("Enrolled", "go", fmt.Sprint(i), 5, taken+1)); err == nil {
					break
				}
			}
			results <- err
		})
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
	require.Positive(t, accepted)
	require.LessOrEqual(t, accepted, 5)
	require.Equal(t, map[string]int{"go": accepted}, h.checkTotals())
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
					events = append(events, enrolls("Enrolled", course, student, capacity, len(next[course])+1))
					ok = ok && !next[course][student] && len(next[course]) < capacity
					next[course][student] = true
				} else {
					events = append(events, enrolls("Unenrolled", course, student, capacity, len(next[course])-1))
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
			events[i] = enrolls("Enrolled", fmt.Sprint(next%courses), fmt.Sprintf("s%d", next), 1<<40, next/courses+1)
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
