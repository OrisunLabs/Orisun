package rules

import (
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

// maxDigits bounds the size of every number, and so the work of calculating.
const maxDigits = 1000

var tooLarge = new(big.Int).Exp(big.NewInt(10), big.NewInt(maxDigits), nil)

// number is an exact number that a rule reads or calculates.
type number struct {
	value *big.Rat
	// places is how many decimal places the number is written with. It follows
	// from the operands and never from the value, so that a rule which works for
	// one amount works for all. It is unrounded after a division.
	places int
	// text is true if any input was text, because an amount that callers write as
	// text may not survive as a JSON number.
	text bool
}

const unrounded = -1

func whole(n int64) *number { return &number{value: new(big.Rat).SetInt64(n)} }

// parseNumber reads raw JSON. A number in text can have any size and decimal
// places. It must have its plain spelling, so that "007" and "7" are not both
// the same number and different texts.
func parseNumber(raw string) (*number, error) {
	n := &number{text: raw[0] == '"'}
	if !n.text && raw[0] != '-' && (raw[0] < '0' || raw[0] > '9') {
		return nil, errors.New("must be a number")
	}
	digits, err := scalarText(raw)
	if err != nil {
		return nil, err
	}
	if len(digits) > maxDigits {
		return nil, fmt.Errorf("has more than %d digits", maxDigits)
	}
	places, plain := decimalPlaces(digits)
	if !plain {
		return nil, errors.New("must be a number")
	}
	n.places = places
	if len(digits) <= 18 && places == 0 {
		value, err := strconv.ParseInt(digits, 10, 64)
		n.value = new(big.Rat).SetInt64(value)
		return n, err
	}
	var ok bool
	if n.value, ok = new(big.Rat).SetString(digits); !ok {
		return nil, errors.New("must be a number")
	}
	return n, nil
}

// decimalPlaces reports whether text is a plain decimal number, such as "-10.50".
func decimalPlaces(text string) (places int, plain bool) {
	negative := strings.HasPrefix(text, "-")
	integer, fraction, dotted := strings.Cut(strings.TrimPrefix(text, "-"), ".")
	if integer == "" || (integer[0] == '0' && len(integer) > 1) || (dotted && fraction == "") {
		return 0, false
	}
	zero := true
	for _, part := range []string{integer, fraction} {
		for i := range len(part) {
			if part[i] < '0' || part[i] > '9' {
				return 0, false
			}
			zero = zero && part[i] == '0'
		}
	}
	return len(fraction), !negative || !zero
}

// calculated checks the size of a result.
func calculated(value *big.Rat, places int, text bool) (*number, error) {
	if places > maxDigits || value.Num().CmpAbs(tooLarge) >= 0 || value.Denom().CmpAbs(tooLarge) >= 0 {
		return nil, fmt.Errorf("the result has more than %d digits", maxDigits)
	}
	return &number{value: value, places: places, text: text}, nil
}

func add(a, b *number) (*number, error) {
	return calculated(new(big.Rat).Add(a.value, b.value), widerPlaces(a, b), a.text || b.text)
}

func subtract(a, b *number) (*number, error) {
	return calculated(new(big.Rat).Sub(a.value, b.value), widerPlaces(a, b), a.text || b.text)
}

func widerPlaces(a, b *number) int {
	if a.places == unrounded || b.places == unrounded {
		return unrounded
	}
	return max(a.places, b.places)
}

func multiply(a, b *number) (*number, error) {
	places := unrounded
	if a.places != unrounded && b.places != unrounded {
		places = a.places + b.places
	}
	return calculated(new(big.Rat).Mul(a.value, b.value), places, a.text || b.text)
}

func divide(a, b *number) (*number, error) {
	if b.value.Sign() == 0 {
		return nil, errors.New("cannot divide by zero")
	}
	return calculated(new(big.Rat).Quo(a.value, b.value), unrounded, a.text || b.text)
}

// Ways to round. Ties are the only difference between the two halves.
const (
	roundHalfUp   = "half_up"   // ties go away from zero
	roundHalfEven = "half_even" // ties go to the even digit
	roundDown     = "down"      // toward zero
	roundUp       = "up"        // away from zero
)

func round(n *number, places int, how string) (*number, error) {
	scaled := new(big.Int).Mul(n.value.Num(), powerOfTen(places))
	negative := scaled.Sign() < 0
	quotient, rest := new(big.Int).QuoRem(scaled.Abs(scaled), n.value.Denom(), new(big.Int))
	away := false
	switch how {
	case roundUp:
		away = rest.Sign() > 0
	case roundHalfUp, roundHalfEven:
		half := rest.Lsh(rest, 1).Cmp(n.value.Denom())
		away = half > 0 || (half == 0 && (how == roundHalfUp || quotient.Bit(0) == 1))
	}
	if away {
		quotient.Add(quotient, big.NewInt(1))
	}
	if negative {
		quotient.Neg(quotient)
	}
	return calculated(new(big.Rat).SetFrac(quotient, powerOfTen(places)), places, n.text || places > 0)
}

func powerOfTen(n int) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

// whole returns a number that counts something.
func (n *number) whole(limit int64) (int, error) {
	if !n.value.IsInt() {
		return 0, errors.New("must be a whole number")
	}
	if !n.value.Num().IsInt64() || n.value.Num().Int64() > limit || n.value.Num().Int64() < -limit {
		return 0, fmt.Errorf("%s is too large", n.value.Num())
	}
	return int(n.value.Num().Int64()), nil
}

// digits is the text of a number that has decimal places.
func (n *number) digits() (string, error) {
	if n.places == unrounded {
		return "", errors.New("a divided number has no fixed number of decimal places; use $round")
	}
	if n.places == 0 {
		return n.value.Num().String(), nil
	}
	return n.value.FloatString(n.places), nil // exact, because places covers every digit
}

func (n *number) json() (string, error) {
	digits, err := n.digits()
	switch {
	case err != nil:
		return "", err
	case n.text || n.places > 0:
		return `"` + digits + `"`, nil
	case !n.value.Num().IsInt64():
		return "", fmt.Errorf("%s does not fit a JSON number; store amounts of this size as text", digits)
	}
	return digits, nil
}
