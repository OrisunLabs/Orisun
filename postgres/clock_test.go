package postgres

import (
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/stretchr/testify/require"
)

// Every event is dated by the supplied clock: those that start a log, and those
// saved with and without rules. Rules see the date that readers get.
func TestPostgresSuppliedClockDatesEveryEvent(t *testing.T) {
	db, saver, getter := newExecutionTest(t)
	at := time.Date(2020, 1, 2, 3, 4, 5, 123456789, time.FixedZone("Lagos", 3600))
	const stored = "2020-01-02T02:04:05.123456Z"
	now := clock(func() time.Time { return at })
	require.NoError(t, runDbScripts(db, "clocked", "public", t.Context(), now))
	var first, other int
	require.NoError(t, db.QueryRow(`SELECT count(*) FILTER (WHERE date_created = $1), count(*) FILTER (WHERE date_created <> $1)
		FROM public.clocked_orisun_es_event`, stored).Scan(&first, &other))
	require.Positive(t, first)
	require.Zero(t, other)

	var before int64
	require.NoError(t, db.QueryRow("SELECT COALESCE(MAX(global_id), -1) FROM public.test_boundary_orisun_es_event").Scan(&before))
	saver.now = now
	for _, event := range []orisun.PreparedEvent{
		ruleTestEvent("Unruled", `{}`),
		ruleTestEvent(rules.DefinedEventType, `{"rule":"dated","on":"Opened","find":{"last":[{"__eventType":"Opened"}]},"require":{
			"date is right":{"$equal":[{"$":"event.at"},{"$":"event.__dateCreated"}]},
			"last date is right":{"$any":[{"$not":{"$equal":[{"$":"last.__eventType"},"Opened"]}},{"$equal":[{"$":"event.at"},{"$":"last.__dateCreated"}]}]}}}`),
		ruleTestEvent("Opened", `{"at":"`+stored+`"}`),
		ruleTestEvent("Opened", `{"at":"`+stored+`"}`),
	} {
		require.NoError(t, flushSaves(t, saver, orisun.PreparedEventBatch{event})[0])
	}
	require.NoError(t, db.QueryRow(`SELECT count(*) FILTER (WHERE date_created <> $1)
		FROM public.test_boundary_orisun_es_event WHERE global_id > $2`, stored, before).Scan(&other))
	require.Zero(t, other)
	batch, err := getter.GetBatch(t.Context(), &orisun.GetEventsRequest{Boundary: "test_boundary", Count: 1, Direction: orisun.Direction_DESC})
	require.NoError(t, err)
	require.True(t, batch[0].DateCreated.Equal(at.Truncate(time.Microsecond)))

	saver.now = nil
	require.NoError(t, flushSaves(t, saver, orisun.PreparedEventBatch{ruleTestEvent("Unruled", `{}`)})[0])
	var recent bool
	require.NoError(t, db.QueryRow(`SELECT date_created::timestamptz > now() - interval '1 hour' FROM public.test_boundary_orisun_es_event ORDER BY global_id DESC LIMIT 1`).Scan(&recent))
	require.True(t, recent, "without a clock the database dates events")
}
