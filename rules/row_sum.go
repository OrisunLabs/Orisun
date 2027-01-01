package rules

import "fmt"

// RowSum adds up a field of rows exactly.
type RowSum struct{ total *number }

// Add adds a raw JSON value a number of times.
func (s *RowSum) Add(raw string, times int64) error {
	n, err := parseNumber(raw)
	if err == nil {
		n, err = multiply(n, whole(times))
	}
	if err == nil && s.total != nil {
		n, err = add(s.total, n)
	}
	if err != nil {
		return fmt.Errorf("cannot add up %s: %w", raw, err)
	}
	s.total = n
	return nil
}

// String returns "0" if nothing was added.
func (s *RowSum) String() string {
	if s.total == nil {
		return "0"
	}
	text, _ := s.total.digits() // sums of plain decimals have a plain spelling
	return text
}
