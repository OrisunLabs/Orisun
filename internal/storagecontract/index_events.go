package storagecontract

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/OrisunLabs/Orisun/indexing"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// IndexEvents verifies that the initial index rules allow exactly the intended
// order of index events, for raw saves that send no consistency check. The
// boundary must have no rules.
func IndexEvents(t *testing.T, saver orisun.EventsSaver, boundary string) {
	t.Helper()
	initial, err := indexing.Rules()
	require.NoError(t, err)
	save := func(events ...orisun.PreparedEvent) error {
		_, _, err := saver.SavePrepared(t.Context(), events, boundary, nil)
		return err
	}
	for i := range initial {
		// Only Orisun can use the real names, when it creates a boundary.
		initial[i].DataJSON = strings.Replace(initial[i].DataJSON, `"$index-`, `"index-`, 1)
	}
	require.NoError(t, save(initial...))

	const defined, ready, failed, dropRequested, dropped = orisun.IndexDefinedEventType, orisun.IndexReadyEventType,
		orisun.IndexFailedEventType, orisun.IndexDropRequestedEventType, orisun.IndexDroppedEventType
	event := func(eventType, index string) orisun.PreparedEvent {
		var event orisun.PreparedEvent
		var err error
		switch eventType {
		case defined:
			var definition indexing.Definition
			definition, err = indexing.NewDefinition(index, []orisun.BoundaryIndexField{{JsonKey: "a"}}, nil, "")
			require.NoError(t, err)
			event, err = definition.Event()
		case ready:
			event, err = indexing.Ready(index)
		case failed:
			event, err = indexing.Failed(index, "disk full")
		case dropRequested:
			event, err = indexing.DropRequested(index)
		case dropped:
			event, err = indexing.Dropped(index)
		}
		require.NoError(t, err)
		return event
	}
	for i, from := range []struct {
		history []string
		allowed []string
	}{
		{nil, []string{defined}},
		{[]string{defined}, []string{ready, failed, dropRequested}},
		{[]string{defined, ready}, []string{failed, dropRequested}},
		{[]string{defined, failed}, []string{defined, dropRequested}},
		{[]string{defined, ready, dropRequested}, []string{defined, dropped}},
		{[]string{defined, ready, dropRequested, dropped}, []string{defined}},
	} {
		for _, next := range []string{defined, ready, failed, dropRequested, dropped} {
			index := fmt.Sprintf("index_%d_%s", i, next)
			var history orisun.PreparedEventBatch
			for _, eventType := range from.history {
				history = append(history, event(eventType, index))
			}
			if len(history) > 0 {
				require.NoError(t, save(history...))
			}
			want := statuscode.FailedPrecondition
			for _, allowed := range from.allowed {
				if allowed == next {
					want = statuscode.OK
				}
			}
			require.Equal(t, want, statuscode.CodeOf(save(event(next, index))), "%s after %v", next, from.history)
		}
	}

	// Racing writers cannot define one index twice.
	var wg sync.WaitGroup
	results := make(chan error, 16)
	for range cap(results) {
		wg.Go(func() { results <- save(event(defined, "contested")) })
	}
	wg.Wait()
	close(results)
	accepted := 0
	for err := range results {
		if err == nil {
			accepted++
		} else {
			require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		}
	}
	require.Equal(t, 1, accepted)
}
