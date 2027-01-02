package sqlite

import (
	"bufio"
	"os"
	"os/exec"
	"testing"

	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/stretchr/testify/require"
)

const lockHolderDir = "ORISUN_TEST_LOCK_HOLDER_DIR"

func directoryConfig(t *testing.T, dir string) c.AppConfig {
	t.Helper()
	cfg, err := c.LoadConfig()
	require.NoError(t, err)
	cfg.Sqlite.Dir = dir
	cfg.Nats.StoreDir = t.TempDir()
	return cfg
}

func requireInUse(t *testing.T, cfg c.AppConfig) {
	t.Helper()
	store, err := Start(t.Context(), cfg, testLogger{})
	require.Equal(t, eventstore.CodeFailedPrecondition, eventstore.CodeOf(err), "%v", err)
	require.ErrorContains(t, err, "already in use")
	require.Nil(t, store)
}

func TestDirectoryBelongsToOneStoreUntilItCloses(t *testing.T) {
	cfg := directoryConfig(t, t.TempDir())
	// Reopening at once proves that Close waits for the files.
	for range 10 {
		store, err := Start(t.Context(), cfg, testLogger{})
		require.NoError(t, err)
		requireInUse(t, cfg)
		store.Close()
	}
}

func TestFailedStartReleasesTheDirectory(t *testing.T) {
	cfg := directoryConfig(t, t.TempDir())
	for _, breakConfig := range []func(*c.AppConfig){
		func(cfg *c.AppConfig) { cfg.Sqlite.GroupCommit.MaxBatchRequests = -1 }, // Fails while opening storage.
		func(cfg *c.AppConfig) { cfg.SubscriptionIdleThreshold = -1 },           // Fails after storage is open.
	} {
		invalid := cfg
		breakConfig(&invalid)
		_, err := Start(t.Context(), invalid, testLogger{})
		require.Error(t, err)
		require.NotContains(t, err.Error(), "already in use")

		store, err := Start(t.Context(), cfg, testLogger{})
		require.NoError(t, err)
		store.Close()
	}
}

func TestDirectoryLockSpansProcessesAndEndsWithThem(t *testing.T) {
	cfg := directoryConfig(t, t.TempDir())
	holder := exec.Command(os.Args[0], "-test.run=^TestHoldDirectoryInAnotherProcess$")
	holder.Env = append(os.Environ(), lockHolderDir+"="+cfg.Sqlite.Dir)
	holder.Stderr = os.Stderr
	output, err := holder.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, holder.Start())
	t.Cleanup(func() { _ = holder.Process.Kill() })
	line, err := bufio.NewReader(output).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "holding\n", line)

	requireInUse(t, cfg)
	require.NoError(t, holder.Process.Kill())
	_ = holder.Wait()
	store, err := Start(t.Context(), cfg, testLogger{})
	require.NoError(t, err)
	store.Close()
}

// TestHoldDirectoryInAnotherProcess is the other process, not a test of its own.
func TestHoldDirectoryInAnotherProcess(t *testing.T) {
	dir := os.Getenv(lockHolderDir)
	if dir == "" {
		t.Skip("runs only as a child of TestDirectoryLockSpansProcessesAndEndsWithThem")
	}
	_, err := Start(t.Context(), directoryConfig(t, dir), testLogger{})
	require.NoError(t, err)
	_, _ = os.Stdout.WriteString("holding\n")
	select {}
}
