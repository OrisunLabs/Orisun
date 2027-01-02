package views

import (
	"errors"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/stretchr/testify/require"
)

// A server that starts has not activated every boundary yet, which is no reason
// to report blocked rows.
func TestReceiverWaitsBeforeItCountsAsUnreachable(t *testing.T) {
	r := &receiver{boundary: "ledger", since: time.Now(), problem: errors.New("not active")}
	_, ready, refused := r.ready()
	require.False(t, ready)
	require.NoError(t, refused)
	r.since = r.since.Add(-unreachableAfter)
	_, ready, refused = r.ready()
	require.True(t, ready)
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(refused))
	require.ErrorContains(t, refused, `boundary "ledger" cannot be reached: not active`)
}
