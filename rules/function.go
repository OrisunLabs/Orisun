package rules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/goccy/go-json"
)

// maxCallDepth bounds how deep functions can call each other.
const maxCallDepth = 100

// Function is a named calculation, which is the data of a $FunctionDefined
// event. It sees only the values it is given, so it has the same result wherever
// it is called. It is immutable and safe for concurrent use.
type Function struct {
	name string
	of   []string
	is   expression
}

// ParseFunction reads the data of a $FunctionDefined event.
func ParseFunction(data string) (*Function, error) {
	if !json.Valid([]byte(data)) {
		return nil, errors.New("function is not valid JSON")
	}
	function := &Function{}
	var body string
	named := false
	err := visitObject(data, func(key, value string) (err error) {
		switch key {
		case "function":
			function.name, err = parseName(value)
		case "of":
			named = true
			var names []string
			if names, err = parseItems(value); err != nil {
				break
			}
			scope := parser{}
			for _, raw := range names {
				var name string
				if name, err = parseName(strings.TrimSpace(raw)); err == nil && name == soFar {
					err = fmt.Errorf("%q belongs to %s", soFar, opFold)
				}
				if err == nil {
					err = scope.introduce(name)
				}
				if err != nil {
					break
				}
			}
			function.of = scope.locals
		case "is":
			body = value
		default:
			return fmt.Errorf("unknown field %q", key)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		return nil
	})
	if err == nil && (function.name == "" || !named || body == "") {
		err = errors.New("function, of, and is are required")
	}
	if err == nil {
		if function.is, err = (parser{inFunction: true, locals: function.of}).parse(body); err != nil {
			err = fmt.Errorf("is: %w", err)
		}
	}
	if err == nil {
		used := make([]bool, len(function.of))
		_ = function.is.visit(func(e *expression) error {
			if e.local && e.slot < len(used) {
				used[e.slot] = true
			}
			return nil
		})
		if i := slices.Index(used, false); i >= 0 {
			err = fmt.Errorf("of: %q is never used", function.of[i])
		}
	}
	if err != nil {
		return nil, fmt.Errorf("invalid function: %w", err)
	}
	return function, nil
}

// calls lists what an expression calls, with the number of values it gives.
func (e *expression) calls(visit func(name string, values int) error) error {
	return e.visit(func(e *expression) error {
		if e.operator != opCall {
			return nil
		}
		return visit(e.names[0], len(e.operands))
	})
}

// checkCallsOf makes sure that everything one expression calls exists.
func (s *Set) checkCallsOf(caller string, e *expression) error {
	return e.calls(func(name string, values int) error {
		function := s.functions[name]
		if function == nil {
			return statuscode.Errorf(statuscode.FailedPrecondition, "%s calls function %q, which is not defined", caller, name)
		}
		if len(function.of) != values {
			return statuscode.Errorf(statuscode.FailedPrecondition, "%s calls function %q with %d values instead of %d", caller, name, values, len(function.of))
		}
		return nil
	})
}

// checkCalls makes sure that every call has a function to go to, and that no
// function can come back to itself.
func (s *Set) checkCalls() error {
	refuse := func(format string, args ...any) error {
		return statuscode.Errorf(statuscode.FailedPrecondition, format, args...)
	}
	check := s.checkCallsOf
	for _, name := range slices.Sorted(maps.Keys(s.byName)) {
		rule := s.byName[name]
		err := rule.visitExpressions(func(e *expression) error { return check(fmt.Sprintf("rule %q", name), e) })
		if err != nil {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(s.types)) {
		err := s.types[name].visitExpressions(func(e *expression) error { return check(fmt.Sprintf("type %q", name), e) })
		if err != nil {
			return err
		}
	}
	depths := make(map[string]int, len(s.functions))
	var depth func(name string, above int) (int, error)
	depth = func(name string, above int) (int, error) {
		if above > maxCallDepth {
			return 0, refuse("function %q calls itself, directly or through others, or calls go deeper than %d functions", name, maxCallDepth)
		}
		if known, ok := depths[name]; ok {
			return known, nil
		}
		deepest := 0
		err := s.functions[name].is.calls(func(called string, _ int) error {
			below, err := depth(called, above+1)
			deepest = max(deepest, below)
			return err
		})
		if err == nil && deepest+1 > maxCallDepth {
			err = refuse("function %q makes calls that go deeper than %d functions", name, maxCallDepth)
		}
		depths[name] = deepest + 1
		return deepest + 1, err
	}
	names := slices.Sorted(maps.Keys(s.functions))
	for _, name := range names {
		if err := check(fmt.Sprintf("function %q", name), &s.functions[name].is); err != nil {
			return err
		}
	}
	for _, name := range names {
		if _, err := depth(name, 1); err != nil {
			return err
		}
	}
	return nil
}
