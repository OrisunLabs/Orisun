package storagecontract

import (
	"embed"
	"fmt"
	"strings"
	"testing"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// The definitions are samples of the language with the results they must always
// have. Logs keep definitions for good, so a sample that was released never
// changes: a new meaning needs a new operator, field, or form, with samples of
// its own. The files hold nothing that is specific to Go, so that other
// implementations and bindings can run them too:
//
//	expressions.json   what an expression gives for an event, or that it is refused
//	forms.json         which values a field of a type accepts
//	applications.json  saves, and what the log and the views hold afterwards
//
// In an expected value, text such as "<1>" stands for a new uuid of version 7:
// the same one wherever it is repeated in a step, and another one elsewhere.
//
//go:embed definitions/*.json
var definitions embed.FS

type definedEvent map[string]any

func readDefinitions(t *testing.T, name string, into any) {
	t.Helper()
	content, err := definitions.ReadFile("definitions/" + name)
	require.NoError(t, err)
	decoder := json.NewDecoder(strings.NewReader(string(content)))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(into))
}

// Definitions runs the samples. Both boundaries must be empty. The one called
// other must have that name, and the store must date events by the clock.
func Definitions(t *testing.T, store *orisun.OrisunServer, boundary, other string, clock *Clock) {
	save := func(boundary string, events ...definedEvent) (coreeventstore.Position, error) {
		sent := make([]orisun.EventWithMapTags, len(events))
		for i, event := range events {
			data := make(map[string]any, len(event))
			for name, value := range event {
				if name != orisun.EventTypeKey {
					data[name] = value
				}
			}
			sent[i] = orisun.EventWithMapTags{EventType: event[orisun.EventTypeKey].(string), Data: data}
		}
		saved, err := store.SaveEventsV2(t.Context(), sent, boundary, nil)
		if err != nil {
			return coreeventstore.Position{}, err
		}
		return coreeventstore.Position{CommitPosition: saved.CommitPosition, PreparePosition: saved.PreparePosition}, nil
	}
	encoded := func(value any) string {
		text, err := json.Marshal(value)
		require.NoError(t, err)
		return string(text)
	}

	t.Run("names", func(t *testing.T) {
		refused := func(err error, why string) {
			t.Helper()
			require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(err), "%v", err)
			require.ErrorContains(t, err, why)
		}
		for _, eventType := range []string{"$Later", "$"} {
			_, err := save(boundary, definedEvent{orisun.EventTypeKey: eventType})
			refused(err, "belong to Orisun")
		}
		for _, eventType := range []string{
			orisun.ViewReadyEventType, orisun.ViewFailedEventType, orisun.ReactionBlockedEventType,
			orisun.IndexReadyEventType, orisun.IndexFailedEventType, orisun.IndexDroppedEventType, "$BoundaryCreated",
		} {
			_, err := save(boundary, definedEvent{orisun.EventTypeKey: eventType, "view": "v", "reaction": "r", "index": "i"})
			refused(err, "reports what Orisun did")
		}
		for _, metadata := range []string{`{"$sent_by":{"reaction":"r"}}`, `{"a":1,"\u0024recorded_by":1}`, `{"$later":null}`} {
			_, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{{EventType: "Named", Data: `{}`, Metadata: metadata}}, boundary, nil)
			refused(err, "belong to Orisun")
		}
		for _, metadata := range []string{`{"a":{"$b":1}}`, `["$b"]`, `{"a$":1}`} {
			_, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{{EventType: "Named", Data: `{"$field":1}`, Metadata: metadata}}, boundary, nil)
			require.NoError(t, err)
		}
		// The rules that Orisun put into the log itself.
		builtIn := eventsOf(t, store, boundary, orisun.RuleDefinedEventType)
		require.NotEmpty(t, builtIn)
		for _, event := range builtIn {
			var rule definedEvent
			require.NoError(t, json.Unmarshal([]byte(event.Data), &rule))
			require.True(t, strings.HasPrefix(rule["rule"].(string), orisun.SystemPrefix))
			rule[orisun.EventTypeKey] = orisun.RuleDefinedEventType
			_, err := save(boundary, rule)
			refused(err, "belong to Orisun")
			_, err = save(boundary, definedEvent{orisun.EventTypeKey: orisun.RuleRetiredEventType, "rule": rule["rule"]})
			refused(err, "belong to Orisun")
		}
	})

	t.Run("expressions", func(t *testing.T) {
		var samples struct {
			Functions []definedEvent
			Event     definedEvent
			Cases     []struct {
				Expression any
				Gives      any
				Refused    string
			}
		}
		readDefinitions(t, "expressions.json", &samples)
		require.NotEmpty(t, samples.Cases)
		for _, function := range samples.Functions {
			function[orisun.EventTypeKey] = orisun.FunctionDefinedEventType
		}
		_, err := save(boundary, samples.Functions...)
		require.NoError(t, err)
		for i, sample := range samples.Cases {
			what := encoded(sample.Expression)
			request, fact := fmt.Sprintf("Ask%d", i), fmt.Sprintf("Answer%d", i)
			_, err := save(boundary, definedEvent{orisun.EventTypeKey: orisun.RuleDefinedEventType, "rule": request, "on": request,
				"record": []any{map[string]any{orisun.EventTypeKey: fact, "gives": sample.Expression}}})
			if sample.Refused == "definition" {
				require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(err), "%s: %v", what, err)
				continue
			}
			require.NoError(t, err, what)
			samples.Event[orisun.EventTypeKey] = request
			_, err = save(boundary, samples.Event)
			if sample.Refused != "" {
				require.Equal(t, "save", sample.Refused, what)
				requireRefusal(t, err, "FAILED_PRECONDITION", "RULE_VIOLATION", nil, what)
				continue
			}
			require.NoError(t, err, what)
			answers := eventsOf(t, store, boundary, fact)
			require.Len(t, answers, 1, what)
			require.NoError(t, matches(map[string]any{"gives": sample.Gives}, answers[0].Data, map[string]string{}), what)
		}
	})

	t.Run("forms", func(t *testing.T) {
		var samples struct {
			Cases []struct {
				Form             any
				Accepts, Refuses []any
			}
		}
		readDefinitions(t, "forms.json", &samples)
		require.NotEmpty(t, samples.Cases)
		for i, sample := range samples.Cases {
			name := fmt.Sprintf("Formed%d", i)
			_, err := save(boundary, definedEvent{orisun.EventTypeKey: orisun.TypeDefinedEventType, "type": name, "fields": map[string]any{"value": sample.Form}})
			require.NoError(t, err, encoded(sample.Form))
			for _, value := range sample.Accepts {
				_, err := save(boundary, definedEvent{orisun.EventTypeKey: name, "value": value})
				require.NoError(t, err, "%s: %s", encoded(sample.Form), encoded(value))
			}
			for _, value := range sample.Refuses {
				_, err := save(boundary, definedEvent{orisun.EventTypeKey: name, "value": value})
				requireRefusal(t, err, "INVALID_ARGUMENT", "TYPE_VIOLATION", map[string]string{"event_type": name}, encoded(sample.Form)+": "+encoded(value))
			}
		}
	})

	var samples struct {
		Applications []struct {
			Name  string
			Steps []struct {
				At       string
				Boundary string
				Save     []definedEvent
				Refused  *struct {
					Code, Reason string
					Metadata     map[string]string
				}
				Holds map[string][]any
				Rows  map[string][]any
			}
		}
	}
	readDefinitions(t, "applications.json", &samples)
	require.NotEmpty(t, samples.Applications)
	for _, application := range samples.Applications {
		t.Run(application.Name, func(t *testing.T) {
			readers := map[string]*viewClient{}
			for i, step := range application.Steps {
				what := fmt.Sprintf("step %d", i+1)
				if step.At != "" {
					clock.Set(step.At)
				}
				in := boundary
				if step.Boundary != "" {
					require.Equal(t, other, step.Boundary, what)
					in = other
				}
				if readers[in] == nil {
					readers[in] = &viewClient{t: t, store: store, boundary: in}
				}
				if len(step.Save) > 0 {
					position, err := save(in, step.Save...)
					if step.Refused != nil {
						requireRefusal(t, err, step.Refused.Code, step.Refused.Reason, step.Refused.Metadata, what)
					} else {
						require.NoError(t, err, what)
						readers[in].last = position
					}
				}
				// Reactions, indexes, and views that are replaced take their time.
				var err error
				for end := time.Now().Add(15 * time.Second); ; time.Sleep(10 * time.Millisecond) {
					err = holds(t, readers[in], step.Holds, step.Rows)
					if err == nil || time.Now().After(end) {
						break
					}
				}
				require.NoError(t, err, what)
			}
		})
	}
}

// holds compares all events of some types, and all rows of some views.
func holds(t *testing.T, c *viewClient, events, rows map[string][]any) error {
	ids := map[string]string{}
	compare := func(what string, wanted []any, got []string) error {
		if len(got) != len(wanted) {
			return fmt.Errorf("%s: want %d, got %d: %v", what, len(wanted), len(got), got)
		}
		for i := range wanted {
			if err := matches(wanted[i], got[i], ids); err != nil {
				return fmt.Errorf("%s %d: %w", what, i+1, err)
			}
		}
		return nil
	}
	for eventType, wanted := range events {
		var got []string
		for _, event := range eventsOf(t, c.store, c.boundary, eventType) {
			got = append(got, event.Data)
		}
		if err := compare(eventType, wanted, got); err != nil {
			return err
		}
	}
	for view, wanted := range rows {
		answer, err := c.read(coreeventstore.ViewRead{Name: view}, 0)
		if err != nil {
			return err
		}
		var got []string
		for _, row := range answer.rows {
			data, err := json.Marshal(row)
			if err != nil {
				return err
			}
			got = append(got, string(data))
		}
		if err := compare(view, wanted, got); err != nil {
			return err
		}
	}
	return nil
}

func requireRefusal(t *testing.T, err error, code, reason string, metadata map[string]string, what string) {
	t.Helper()
	codes := map[string]statuscode.Code{"FAILED_PRECONDITION": statuscode.FailedPrecondition, "INVALID_ARGUMENT": statuscode.InvalidArgument}
	require.Contains(t, codes, code, what)
	require.Error(t, err, what)
	require.Equal(t, codes[code], statuscode.CodeOf(err), "%s: %v", what, err)
	if reason == "" {
		return
	}
	var refusal interface {
		Reason() string
		Metadata() map[string]string
	}
	require.ErrorAs(t, err, &refusal, what)
	require.Equal(t, reason, refusal.Reason(), "%s: %v", what, err)
	for key, value := range metadata {
		require.Equal(t, value, refusal.Metadata()[key], "%s: %s: %v", what, key, err)
	}
}

// matches compares JSON by value: 1 and "1" differ. ids are the uuids that
// texts such as "<1>" stand for so far.
func matches(wanted any, data string, ids map[string]string) error {
	var got any
	decoder := json.NewDecoder(strings.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&got); err != nil {
		return err
	}
	var compare func(wanted, got any) bool
	compare = func(wanted, got any) bool {
		switch wanted := wanted.(type) {
		case map[string]any:
			got, ok := got.(map[string]any)
			if !ok || len(got) != len(wanted) {
				return false
			}
			for name := range wanted {
				if value, exists := got[name]; !exists || !compare(wanted[name], value) {
					return false
				}
			}
			return true
		case []any:
			got, ok := got.([]any)
			if !ok || len(got) != len(wanted) {
				return false
			}
			for i := range wanted {
				if !compare(wanted[i], got[i]) {
					return false
				}
			}
			return true
		case string:
			if !strings.HasPrefix(wanted, "<") {
				break
			}
			text, _ := got.(string)
			if known, ok := ids[wanted]; ok {
				return text == known
			}
			id, err := uuid.Parse(text)
			if err != nil || id.Version() != 7 || id.String() != text {
				return false
			}
			for _, other := range ids {
				if other == text {
					return false
				}
			}
			ids[wanted] = text
			return true
		}
		return wanted == got
	}
	if !compare(wanted, got) {
		expected, err := json.Marshal(wanted)
		if err != nil {
			return err
		}
		return fmt.Errorf("want %s, got %s", expected, data)
	}
	return nil
}
