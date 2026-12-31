package rules

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIndexNeeds(t *testing.T) {
	for _, tc := range []struct {
		name, latest, outcome string
		want                  []string // selective fields | index fields
	}{
		{"event type alone", `{"__eventType":"A"}`, `{"__eventType":"A"}`, nil},
		{"reference", `{"__eventType":"A","x":{"$event":"x"}}`, `{"status":"open"}`, []string{"x|x,__eventType"}},
		{"literals beside a reference", `{"__eventType":"A","b":"1","x":{"$event":"x"}}`, `{"c":"1"}`, []string{"x|x,b,__eventType"}},
		{"literal without event type", `{"b":"1"}`, `{"b":"1"}`, []string{"b|b", "b|b"}},
		{"outcome not isolated by its context", `{"__eventType":"A"}`, `{"status":"open"}`, []string{"status|status,__eventType"}},
		{"several references", `{"y":{"$event":"q"},"x":{"$event":"p"}}`, `{"c":"1"}`, []string{"x,y|x,y"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule, err := Parse(`{"rule":"r","on":"A","latest":[` + tc.latest + `],"reject_unless":[` + tc.outcome + `]}`)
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
