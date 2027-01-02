package rules

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSet(t *testing.T) {
	define := func(name, on string) Change {
		change, err := ParseChange(DefinedEventType, fmt.Sprintf(`{"rule":%q,"on":%q,"find":{"found":[{"a":"1"}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.b"},"2"]}}}]}`, name, on))
		require.NoError(t, err)
		return change
	}
	retire, err := ParseChange(RetiredEventType, `{"rule":"b","reason":"no longer needed"}`)
	require.NoError(t, err)
	names := func(set *Set, on string) (result []string) {
		for _, rule := range set.For(on) {
			result = append(result, rule.Name())
		}
		return result
	}

	var empty *Set
	require.Empty(t, empty.For("E"))
	first := empty.With(define("b", "E"), define("a", "E"))
	require.Equal(t, []string{"a", "b"}, names(first, "E"))

	replaced := first.With(define("a", "F"))
	require.Equal(t, []string{"b"}, names(replaced, "E"))
	require.Equal(t, []string{"a"}, names(replaced, "F"))
	require.Equal(t, []string{"a", "b"}, names(first, "E"), "sets are immutable")

	require.Equal(t, []string{"a"}, names(first.With(retire), "E"))
	require.Equal(t, []string{"a", "b"}, names(first.With(retire, define("b", "E")), "E"))
	require.Empty(t, empty.With(retire).For("E"))

	for _, data := range []string{`{`, `[]`, `{}`, `{"rule":1}`, `{"rule":""}`, `{"rule":"a","rule":"b"}`} {
		_, err := ParseChange(RetiredEventType, data)
		require.Error(t, err, data)
	}
}
