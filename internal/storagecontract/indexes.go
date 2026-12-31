package storagecontract

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/indexing"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// IndexDatabase looks behind the log, at the indexes the database really has.
type IndexDatabase struct {
	// Stored returns the definition that the database holds for an index, or "".
	Stored func(index string) string
	// CreateForeign makes an index that Orisun does not know, under the physical
	// name that Orisun would use. Drop removes any index.
	CreateForeign func(index string)
	Drop          func(index string)
}

// Indexes verifies that the database follows index events, whoever saves them
// and wherever a controller stops.
func Indexes(t *testing.T, backend IndexBackend, boundary string, database IndexDatabase) {
	hooks := &hookedIndexes{Physical: backend.Physical}
	backend.Physical = hooks
	manager := indexing.NewManager(backend.Saver, backend.Reader, hooks)
	text := func(key string) []orisun.BoundaryIndexField {
		return []orisun.BoundaryIndexField{{JsonKey: key, ValueType: "text"}}
	}
	run := func(t *testing.T) {
		controllers := backend.StartControllers(context.Background())
		controllers.StartBoundary(boundary)
		t.Cleanup(controllers.Stop)
	}
	save := func(t *testing.T, event orisun.PreparedEvent, err error) {
		t.Helper()
		require.NoError(t, err)
		_, _, err = backend.Saver.SavePrepared(t.Context(), orisun.PreparedEventBatch{event}, boundary, nil)
		require.NoError(t, err)
	}
	define := func(t *testing.T, index, key string) {
		t.Helper()
		definition, err := indexing.NewDefinition(index, text(key), nil, "")
		require.NoError(t, err)
		event, err := definition.Event()
		save(t, event, err)
	}
	requestDrop := func(t *testing.T, index string) {
		t.Helper()
		event, err := indexing.DropRequested(index)
		save(t, event, err)
	}
	// history returns the events of one index, oldest first.
	history := func(t *testing.T, index string) (events []orisun.ReadEvent, types []string) {
		t.Helper()
		query := &orisun.Query{}
		for _, eventType := range []string{orisun.IndexDefinedEventType, orisun.IndexReadyEventType, orisun.IndexFailedEventType, orisun.IndexDropRequestedEventType, orisun.IndexDroppedEventType} {
			query.Criteria = append(query.Criteria, &orisun.Criterion{Tags: []*orisun.Tag{{Key: orisun.EventTypeKey, Value: eventType}, {Key: "index", Value: index}}})
		}
		from := orisun.FirstPosition()
		events, err := backend.Reader.GetBatch(t.Context(), &orisun.GetEventsRequest{Boundary: boundary, Query: query, FromPosition: &from, Count: 100})
		require.NoError(t, err)
		for _, event := range events {
			types = append(types, event.EventType)
		}
		return events, types
	}
	settles := func(t *testing.T, index string, want ...string) {
		t.Helper()
		var types []string
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			if _, types = history(t, index); len(types) >= len(want) {
				break
			}
		}
		require.Equal(t, want, types)
	}
	const defined, ready, failed, dropRequested, dropped = orisun.IndexDefinedEventType, orisun.IndexReadyEventType,
		orisun.IndexFailedEventType, orisun.IndexDropRequestedEventType, orisun.IndexDroppedEventType

	t.Run("the API is shorthand for events", func(t *testing.T) {
		run(t)
		ctx := t.Context()
		require.NoError(t, manager.CreateBoundaryIndex(ctx, boundary, "lookup", text("username"), nil, ""))
		require.Contains(t, database.Stored("lookup"), "username")
		require.NoError(t, manager.CreateBoundaryIndex(ctx, boundary, "lookup", text("username"), nil, "AND"))
		settles(t, "lookup", defined, ready)
		err := manager.CreateBoundaryIndex(ctx, boundary, "lookup", text("email"), nil, "")
		require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(err), "%v", err)

		// An index defined by a plain save is the same kind of index.
		define(t, "another", "email")
		require.NoError(t, manager.CreateBoundaryIndex(ctx, boundary, "another", text("email"), nil, ""))
		indexes, err := manager.ListBoundaryIndexes(ctx, boundary)
		require.NoError(t, err)
		require.Equal(t, []orisun.BoundaryIndex{
			{Name: "another", Fields: text("email"), Combinator: "AND", State: "ready"},
			{Name: "lookup", Fields: text("username"), Combinator: "AND", State: "ready"},
		}, indexes)
		index, err := manager.GetBoundaryIndex(ctx, boundary, "lookup")
		require.NoError(t, err)
		require.Equal(t, indexes[1], *index)

		require.NoError(t, manager.DropBoundaryIndex(ctx, boundary, "lookup"))
		require.Empty(t, database.Stored("lookup"))
		_, err = manager.GetBoundaryIndex(ctx, boundary, "lookup")
		require.Equal(t, statuscode.NotFound, statuscode.CodeOf(err), "%v", err)
		require.NoError(t, manager.DropBoundaryIndex(ctx, boundary, "lookup"))
		settles(t, "lookup", defined, ready, dropRequested, dropped)
		require.NoError(t, manager.DropBoundaryIndex(ctx, boundary, "never"))
		settles(t, "never")
	})

	t.Run("a definition can replace a drop that was not carried out", func(t *testing.T) {
		require.NoError(t, NewSynchronousIndexes(backend).CreateBoundaryIndex(t.Context(), boundary, "replaced", text("old_key"), nil, ""))
		requestDrop(t, "replaced")
		define(t, "replaced", "new_key")
		run(t)
		settles(t, "replaced", defined, ready, dropRequested, defined, ready)
		require.Contains(t, database.Stored("replaced"), "new_key")
		require.NotContains(t, database.Stored("replaced"), "old_key")
	})

	t.Run("an impossible definition fails and can be retried", func(t *testing.T) {
		run(t)
		save(t, orisun.PreparedEvent{EventType: defined, DataJSON: `{"index":"typo","field":[]}`, MetadataJSON: "{}"}, nil)
		settles(t, "typo", defined, failed)
		define(t, "typo", "a")
		settles(t, "typo", defined, failed, defined, ready)
		define(t, "bad name", "a")
		settles(t, "bad name", defined, failed)
		// A name that is not text settles too.
		save(t, orisun.PreparedEvent{EventType: defined, DataJSON: `{"index":1000000000000000000,"fields":[{"key":"a"}]}`, MetadataJSON: "{}"}, nil)
		settles(t, "1000000000000000000", defined, failed)

		err := manager.CreateBoundaryIndex(t.Context(), boundary, "bad-name", text("a"), nil, "")
		require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(err), "%v", err)
		settles(t, "bad-name")
	})

	t.Run("an index of someone else is left alone", func(t *testing.T) {
		run(t)
		database.CreateForeign("foreign")
		want := database.Stored("foreign")
		require.NotEmpty(t, want)
		err := manager.CreateBoundaryIndex(t.Context(), boundary, "foreign", text("a"), nil, "")
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		require.ErrorContains(t, err, "did not create")
		require.NoError(t, manager.DropBoundaryIndex(t.Context(), boundary, "foreign"))
		require.Equal(t, want, database.Stored("foreign"))
		database.Drop("foreign")
		require.NoError(t, manager.CreateBoundaryIndex(t.Context(), boundary, "foreign", text("a"), nil, ""))
	})

	t.Run("work interrupted before its outcome continues from the log", func(t *testing.T) {
		run(t)
		interrupted := func(requested string) {
			hooks.once("crash", func() error { return errors.New("simulated crash") })
			hooks.then("crash", func() error {
				events, _ := history(t, "crash")
				require.Equal(t, requested, events[len(events)-1].EventType, "no outcome is recorded")
				return nil
			})
		}
		interrupted(defined)
		define(t, "crash", "a")
		settles(t, "crash", defined, ready)
		interrupted(dropRequested)
		requestDrop(t, "crash")
		settles(t, "crash", defined, ready, dropRequested, dropped)
		require.Empty(t, database.Stored("crash"))
	})

	t.Run("an outcome answers the request that was carried out", func(t *testing.T) {
		run(t)
		// The rule alone would accept $IndexReady for the second definition too.
		hooks.once("moving", func() error {
			requestDrop(t, "moving")
			define(t, "moving", "new_key")
			return nil
		})
		define(t, "moving", "old_key")
		settles(t, "moving", defined, dropRequested, defined, ready)
		require.Contains(t, database.Stored("moving"), "new_key")
		hooks.once("moving", func() error { define(t, "moving", "old_key"); return nil })
		requestDrop(t, "moving")
		settles(t, "moving", defined, dropRequested, defined, ready, dropRequested, defined, ready)
		require.Contains(t, database.Stored("moving"), "old_key")
	})

	t.Run("a drop request interrupts a build", func(t *testing.T) {
		run(t)
		building := make(chan struct{})
		hooks.during("endless", func(ctx context.Context) error {
			close(building)
			<-ctx.Done()
			return ctx.Err()
		})
		define(t, "endless", "a")
		<-building
		hooks.during("endless", nil)
		require.NoError(t, manager.DropBoundaryIndex(t.Context(), boundary, "endless"))
		settles(t, "endless", defined, dropRequested, dropped)
	})

	t.Run("an index that cannot be built now does not hold up others", func(t *testing.T) {
		run(t)
		hooks.during("stuck", func(context.Context) error { return errors.New("disk full") })
		define(t, "stuck", "a")
		require.NoError(t, manager.CreateBoundaryIndex(t.Context(), boundary, "free", text("a"), nil, ""))
		settles(t, "stuck", defined)
		hooks.during("stuck", nil)
		settles(t, "stuck", defined, ready)
	})

	t.Run("a caller that stops waiting withdraws nothing", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, manager.CreateBoundaryIndex(ctx, boundary, "patient", text("a"), nil, ""), context.DeadlineExceeded)
		run(t)
		settles(t, "patient", defined, ready)
	})

	t.Run("a missing index is reported and not rebuilt", func(t *testing.T) {
		require.NoError(t, NewSynchronousIndexes(backend).CreateBoundaryIndex(t.Context(), boundary, "lost", text("a"), nil, ""))
		database.Drop("lost")
		run(t)
		settles(t, "lost", defined, ready, failed)
		require.Empty(t, database.Stored("lost"))
	})

	t.Run("racing callers define an index once", func(t *testing.T) {
		run(t)
		keys := []string{"first_key", "second_key"}
		results := make([]error, 16)
		var callers sync.WaitGroup
		for i := range results {
			callers.Go(func() {
				results[i] = manager.CreateBoundaryIndex(t.Context(), boundary, "race", text(keys[i%2]), nil, "")
			})
		}
		callers.Wait()
		winner, err := manager.GetBoundaryIndex(t.Context(), boundary, "race")
		require.NoError(t, err)
		for i, err := range results {
			if winner.Fields[0].JsonKey == keys[i%2] {
				require.NoError(t, err)
			} else {
				require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(err), "%v", err)
			}
		}
		settles(t, "race", defined, ready)
	})

	t.Run("the database can hold a definition from far back", func(t *testing.T) {
		require.NoError(t, NewSynchronousIndexes(backend).CreateBoundaryIndex(t.Context(), boundary, "old", text("old_key"), nil, ""))
		failure, err := indexing.Failed("old", "lost")
		require.NoError(t, err)
		for range 11 { // more than one page of definitions
			var events orisun.PreparedEventBatch
			for i := range 100 {
				retry := orisun.PreparedEvent{EventType: defined, DataJSON: fmt.Sprintf(`{"index":"old","fields":[{"key":"key_%d"}]}`, i), MetadataJSON: "{}"}
				events = append(events, failure, retry)
			}
			_, _, err := backend.Saver.SavePrepared(t.Context(), events, boundary, nil)
			require.NoError(t, err)
		}
		run(t)
		require.NoError(t, manager.CreateBoundaryIndex(t.Context(), boundary, "old", text("key_99"), nil, ""))
		require.Contains(t, database.Stored("old"), "key_99")
	})
}

// hookedIndexes interferes with one index's changes: during replaces them, and
// once and then run after them, before the outcome is recorded.
type hookedIndexes struct {
	indexing.Physical
	mu       sync.Mutex
	replaced map[string]func(context.Context) error
	after    map[string][]func() error
}

func (h *hookedIndexes) during(index string, change func(context.Context) error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.replaced == nil {
		h.replaced = make(map[string]func(context.Context) error)
	}
	h.replaced[index] = change
}

func (h *hookedIndexes) once(index string, hook func() error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.after = map[string][]func() error{index: {hook}}
}

func (h *hookedIndexes) then(index string, hook func() error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.after[index] = append(h.after[index], hook)
}

func (h *hookedIndexes) change(ctx context.Context, index string, change func() error) error {
	h.mu.Lock()
	replaced := h.replaced[index]
	h.mu.Unlock()
	if replaced != nil {
		return replaced(ctx)
	}
	if err := change(); err != nil {
		return err
	}
	h.mu.Lock()
	var hook func() error
	if waiting := h.after[index]; len(waiting) > 0 {
		hook, h.after[index] = waiting[0], waiting[1:]
	}
	h.mu.Unlock()
	if hook == nil {
		return nil
	}
	return hook()
}

func (h *hookedIndexes) Hold(ctx context.Context, boundary string) (indexing.Held, error) {
	held, err := h.Physical.Hold(ctx, boundary)
	if err != nil {
		return nil, err
	}
	return hookedHold{held, h}, nil
}

type hookedHold struct {
	indexing.Held
	hooks *hookedIndexes
}

func (h hookedHold) EnsureIndex(ctx context.Context, definition indexing.Definition, earlier []indexing.Definition) error {
	return h.hooks.change(ctx, definition.Index, func() error { return h.Held.EnsureIndex(ctx, definition, earlier) })
}

func (h hookedHold) RemoveIndex(ctx context.Context, index string, definitions []indexing.Definition) error {
	return h.hooks.change(ctx, index, func() error { return h.Held.RemoveIndex(ctx, index, definitions) })
}
