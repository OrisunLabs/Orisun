//go:build unix

package e2e

import (
	"os"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The application owns its signals; it must get to close the store itself.
func TestStoreLeavesSignalsToTheHostApplication(t *testing.T) {
	received := make(chan os.Signal, 2)
	signal.Notify(received, syscall.SIGINT, syscall.SIGTERM)
	t.Cleanup(func() { signal.Stop(received) })
	store := sqliteDeployment(t).startWith(t, "orders")

	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		require.NoError(t, syscall.Kill(os.Getpid(), sig))
		require.Equal(t, sig, <-received)
	}
	time.Sleep(time.Second) // The NATS server would exit the process by now.
	require.NoError(t, store.NATSConnection().FlushTimeout(time.Second))
}
