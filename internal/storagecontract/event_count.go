package storagecontract

import (
	"context"
	"testing"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

type EventCounter interface {
	GetEventsCount(ctx context.Context, boundary string) (int, error)
	AdvanceEventCount(ctx context.Context, boundary, projectorName string, position *orisun.Position) (int, bool, error)
	GetProjectorLastPosition(ctx context.Context, projectorName string) (*orisun.Position, error)
}

// EventCount verifies that a projector counts every event exactly once, even
// when it lags the log or an event is redelivered. The boundary must be empty.
func EventCount(t *testing.T, saver orisun.EventsSaver, reader orisun.EventsRetriever, counter EventCounter, boundary string) {
	t.Helper()
	ctx := t.Context()
	projector := "Event_Count_Projection__" + boundary
	batch := orisun.PreparedEventBatch{}
	for range 3 {
		batch = append(batch, orisun.PreparedEventBatch{{EventType: "Counted", DataJSON: `{}`, MetadataJSON: `{}`}}...)
	}
	// All events, including several of one save, are stored before any is counted.
	for range 2 {
		_, _, err := saver.SavePrepared(ctx, batch, boundary, nil)
		require.NoError(t, err)
	}
	events, err := reader.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: boundary, Count: 10, Direction: orisun.Direction_ASC})
	require.NoError(t, err)
	require.Len(t, events, 6)

	for i, event := range events {
		position := orisun.Position{CommitPosition: event.CommitPosition, PreparePosition: event.PreparePosition}
		count, advanced, err := counter.AdvanceEventCount(ctx, boundary, projector, &position)
		require.NoError(t, err)
		require.True(t, advanced)
		require.Equal(t, i+1, count)

		// Redelivering this event or an earlier one changes nothing.
		for _, seen := range events[:i+1] {
			count, advanced, err = counter.AdvanceEventCount(ctx, boundary, projector, &orisun.Position{CommitPosition: seen.CommitPosition, PreparePosition: seen.PreparePosition})
			require.NoError(t, err)
			require.False(t, advanced)
			require.Equal(t, i+1, count)
		}
		stored, err := counter.GetEventsCount(ctx, boundary)
		require.NoError(t, err)
		require.Equal(t, i+1, stored)
		checkpoint, err := counter.GetProjectorLastPosition(ctx, projector)
		require.NoError(t, err)
		require.Equal(t, position, *checkpoint)
	}
}
