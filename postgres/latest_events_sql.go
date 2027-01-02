package postgres

import (
	"sort"
	"strconv"
	"strings"

	eventstore "github.com/OrisunLabs/Orisun/orisun"
)

const latestEventColumns = "stored.transaction_id, stored.global_id, stored.event_type, stored.data::TEXT AS data, stored.date_created"

// latestEventsSQL finds the latest stored event for each criterion. Rows start
// with the 1-based number of their criterion; one that matches nothing has no
// row. The query is nil if there are no criteria.
//
// PostgreSQL plans every subquery separately, which takes longer than running
// it. Criteria that differ only in the value of one field therefore share a
// subquery. The other values stay constants, because PostgreSQL uses a partial
// index only if constants prove its condition. An index whose condition is on
// the field that differs is not used for a shared subquery.
//
// before, unless nil, holds a position for each criterion, which then finds
// only earlier events.
func latestEventsSQL(table string, criteria []map[string]any, before []int64) (*string, error) {
	if len(criteria) == 0 {
		return nil, nil
	}
	type group struct {
		variable string
		members  []int
	}
	var groups []*group
	shapes := make(map[string][]int)
	var order []string
	for i, fields := range criteria {
		shape, equality := equalityShape(fields)
		if !equality {
			groups = append(groups, &group{members: []int{i}})
			continue
		}
		if shapes[shape] == nil {
			order = append(order, shape)
		}
		shapes[shape] = append(shapes[shape], i)
	}
	for _, shape := range order {
		members := shapes[shape]
		variable := mostVariedField(criteria, members)
		byConstants := make(map[string]*group)
		for _, i := range members {
			var constants strings.Builder
			for _, key := range sortedFields(criteria[i]) {
				if key != variable {
					value := criteria[i][key].(string)
					constants.WriteString(strconv.Itoa(len(value)) + ":" + value)
				}
			}
			shared := byConstants[constants.String()]
			if shared == nil {
				shared = &group{variable: variable}
				byConstants[constants.String()] = shared
				groups = append(groups, shared)
			}
			shared.members = append(shared.members, i)
		}
	}

	var query strings.Builder
	for n, g := range groups {
		if n > 0 {
			query.WriteString(" UNION ALL ")
		}
		first := criteria[g.members[0]]
		if len(g.members) == 1 {
			condition, err := storedRow("stored.").criterionSQL(first)
			if err != nil {
				return nil, err
			}
			if before != nil {
				condition = "(" + condition + ") AND stored.global_id < " + strconv.FormatInt(before[g.members[0]], 10)
			}
			query.WriteString("(SELECT " + strconv.Itoa(g.members[0]+1) + "::INT, " + latestEventColumns + " FROM " + table +
				" stored WHERE " + condition + " ORDER BY stored.global_id DESC LIMIT 1)")
			continue
		}
		condition, err := storedRow("stored.").criterionSQLWith(first, g.variable, "wanted.value")
		if err != nil {
			return nil, err
		}
		columns := "id, value"
		if before != nil {
			columns += ", before"
			condition = "(" + condition + ") AND stored.global_id < wanted.before"
		}
		query.WriteString("(SELECT wanted.id, latest.* FROM (VALUES ")
		for m, i := range g.members {
			if m > 0 {
				query.WriteByte(',')
			}
			// No field differs if the criteria are the same but for before.
			value, _ := criteria[i][g.variable].(string)
			query.WriteString("(" + strconv.Itoa(i+1) + "," + postgresQuoteLiteral(value) + "::TEXT")
			if before != nil {
				query.WriteString("," + strconv.FormatInt(before[i], 10) + "::BIGINT")
			}
			query.WriteByte(')')
		}
		query.WriteString(") AS wanted(" + columns + ") CROSS JOIN LATERAL (SELECT " + latestEventColumns + " FROM " + table +
			" stored WHERE " + condition + " ORDER BY stored.global_id DESC LIMIT 1) AS latest)")
	}
	text := query.String()
	return &text, nil
}

func sortedFields(fields map[string]any) []string {
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// equalityShape identifies the fields of a criterion that only tests equality.
func equalityShape(fields map[string]any) (shape string, equality bool) {
	var b strings.Builder
	for _, key := range sortedFields(fields) {
		if _, ok := fields[key].(string); !ok {
			return "", false
		}
		b.WriteString(strconv.Itoa(len(key)) + ":" + key)
	}
	return b.String(), true
}

// mostVariedField returns the field with the most distinct values. The event
// type is never chosen: it has few values, and partial indexes often name it.
func mostVariedField(criteria []map[string]any, members []int) (field string) {
	most := 0
	for _, key := range sortedFields(criteria[members[0]]) {
		if key == eventstore.EventTypeKey {
			continue
		}
		distinct := make(map[string]struct{})
		for _, i := range members {
			distinct[criteria[i][key].(string)] = struct{}{}
		}
		if len(distinct) > most {
			field, most = key, len(distinct)
		}
	}
	return field
}
