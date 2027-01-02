package rules

import (
	"errors"
	"fmt"
	"sync"
	"time"
	_ "time/tzdata" // a server may run where the system has no time zones
)

// day is a date without a time or a zone, held as midnight UTC.
type day struct{ time.Time }

func (d day) text() string { return d.Format(time.DateOnly) }

func isDate(text string) bool { return len(text) == 10 && text[4] == '-' && text[7] == '-' }

func isMoment(text string) bool { return len(text) > 19 && text[4] == '-' && text[10] == 'T' }

func parseDate(text string) (day, error) {
	if isDate(text) {
		if at, err := time.Parse(time.DateOnly, text); err == nil {
			return checkedDay(at)
		}
	}
	return day{}, errors.New(`must be a date, such as "2026-12-31"`)
}

func parseMoment(text string) (time.Time, error) {
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return at, errors.New(`must be a moment with its offset, such as "2026-12-31T17:30:00Z"`)
	}
	return at, nil
}

// checkedDay keeps dates within what their text can hold.
func checkedDay(at time.Time) (day, error) {
	if at.Year() < 1 || at.Year() > 9999 {
		return day{}, errors.New("the date is outside the years 1 to 9999")
	}
	return day{at}, nil
}

func newDay(year, month, date int) (day, error) {
	at := time.Date(year, time.Month(month), date, 0, 0, 0, 0, time.UTC)
	if at.Year() != year || int(at.Month()) != month || at.Day() != date {
		return day{}, fmt.Errorf("%d-%d-%d is not a date", year, month, date)
	}
	return checkedDay(at)
}

// maxDays covers every interval between two dates.
const maxDays = 4_000_000

func (d day) addDays(days int) (day, error) { return checkedDay(d.AddDate(0, 0, days)) }

// addMonths keeps the day of the month, or takes the last day of a shorter one.
func (d day) addMonths(months int) (day, error) {
	first := time.Date(d.Year(), d.Month()+time.Month(months), 1, 0, 0, 0, 0, time.UTC)
	last := first.AddDate(0, 1, -1).Day()
	return checkedDay(first.AddDate(0, 0, min(d.Day(), last)-1))
}

func daysBetween(from, to day) int64 { return (to.Unix() - from.Unix()) / (24 * 60 * 60) }

// timeZones caches what was loaded, because loading reads a file and rules run
// while other writers wait. Unknown names are not cached, so it stays small.
var timeZones sync.Map

func timeZone(name string) (*time.Location, error) {
	if zone, ok := timeZones.Load(name); ok {
		return zone.(*time.Location), nil
	}
	zone, err := time.LoadLocation(name)
	if err != nil || name == "" || name == "Local" {
		return nil, fmt.Errorf("%q is not a time zone, such as %q", name, "Africa/Lagos")
	}
	timeZones.Store(name, zone)
	return zone, nil
}

func dateIn(at time.Time, zone *time.Location) (day, error) {
	return newDay(at.In(zone).Year(), int(at.In(zone).Month()), at.In(zone).Day())
}
