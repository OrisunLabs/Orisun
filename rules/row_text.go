package rules

import (
	"strings"
	"time"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
)

// Rows are compared and put in order by text that Orisun works out, and not by
// what a database makes of JSON. Every database then agrees, and comparing bytes
// is enough. The first letter keeps the kinds apart:
//
//	b0, b1  false and true
//	n...    a JSON number, by its value
//	s...    text, by its characters
//	t...    a moment in UTC with all nine decimal places of its seconds, because
//	        "...00.5Z" comes before "...00Z" as text
const momentRowText = "2006-01-02T15:04:05.000000000"

// rowText reports false for a value that is not single.
func rowText(raw string) (string, bool) {
	switch raw[0] {
	case '"':
		text, err := scalarText(raw)
		if err != nil {
			return "", false
		}
		if at, ok := canonicalMoment(text); ok {
			return "t" + at, true
		}
		return "s" + text, true
	case 't':
		return "b1", true
	case 'f':
		return "b0", true
	case 'n', '{', '[':
		return "", false
	}
	text, ok := eventdata.OrderedNumber(raw)
	return "n" + text, ok
}

func canonicalMoment(text string) (string, bool) {
	if !isMoment(text) {
		return "", false
	}
	at, err := parseMoment(text)
	if err != nil || at.Year() < 0 || at.Year() > 9999 || at.UTC().Format(time.RFC3339Nano) != text {
		return "", false
	}
	return at.UTC().Format(momentRowText), true
}

// RowTexts lists what stands for each value that reads as text, as in any
// query: "12" finds both the number and the text.
func RowTexts(text string) []string {
	if at, ok := canonicalMoment(text); ok {
		return []string{"t" + at}
	}
	texts := []string{"s" + text}
	switch text {
	case "true":
		texts = append(texts, "b1")
	case "false":
		texts = append(texts, "b0")
	default:
		if number, ok := eventdata.OrderedNumber(text); ok {
			texts = append(texts, "n"+number)
		}
	}
	return texts
}

// RowRange lies between two texts.
type RowRange struct {
	From, To            string
	AfterFrom, BeforeTo bool // the end itself is not part of the range
}

// RowRanges lists what a comparison with "lt", "lte", "gt", or "gte" allows. Only
// values of one kind can be compared. A date is also the start of its day in UTC.
func RowRanges(operator, text string) []RowRange {
	limits := []string{"s" + text}
	if number, ok := eventdata.OrderedNumber(text); ok {
		limits = append(limits, "n"+number)
	} else if isDate(text) {
		limits = append(limits, "t"+text)
	} else if isMoment(text) {
		if at, err := parseMoment(text); err == nil {
			limits = []string{"t" + at.UTC().Format(momentRowText)}
		}
	}
	ranges := make([]RowRange, len(limits))
	for i, limit := range limits {
		if strings.HasPrefix(operator, "l") {
			ranges[i] = RowRange{From: limit[:1], To: limit, BeforeTo: operator == "lt"}
		} else {
			ranges[i] = RowRange{From: limit, To: string(limit[0] + 1), AfterFrom: operator == "gt", BeforeTo: true}
		}
	}
	return ranges
}
