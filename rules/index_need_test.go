package rules

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIndexNeeds(t *testing.T) {
	rule, err := Parse(`{"rule":"r","on":"A","id":"key"}`)
	require.NoError(t, err)
	needs := rule.IndexNeeds()
	require.Len(t, needs, 1, "every save looks its id up")
	require.Equal(t, []string{"key"}, needs[0].Selective)
	for _, tc := range []struct {
		name, criteria string
		want           []string // selective fields | index fields
	}{
		{"event type alone", `{"__eventType":"A"}`, nil},
		{"reference", `{"__eventType":"A","x":{"$":"event.x"}}`, []string{"x|x,__eventType"}},
		{"literals beside a reference", `{"__eventType":"A","b":"1","x":{"$":"event.x"}}`, []string{"x|x,b,__eventType"}},
		{"literal without event type", `{"b":"1"}`, []string{"b|b"}},
		{"several references", `{"y":{"$":"event.q"},"x":{"$":"event.p"}}`, []string{"x,y|x,y"}},
		{"several criteria", `{"x":{"$":"event.x"}},{"__eventType":"A"},{"y":{"$":"event.x"}}`, []string{"x|x", "y|y"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule, err := Parse(`{"rule":"r","on":"A","find":{"l":[` + tc.criteria + `]},"require":[{"allowed":{"$equal":[{"$":"l.a"},1]}}]}`)
			require.NoError(t, err)
			var got []string
			for _, need := range rule.IndexNeeds() {
				var fields []string
				for _, field := range need.Fields {
					require.Equal(t, "text", field.ValueType)
					fields = append(fields, field.JsonKey)
				}
				got = append(got, strings.Join(need.Selective, ",")+"|"+strings.Join(fields, ","))
			}
			require.Equal(t, tc.want, got)
		})
	}
}
