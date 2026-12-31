package sqlite

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/stretchr/testify/require"
)

const lockHelperDir = "ORISUN_TEST_LOCK_DIR"

func startLockTestRuntime(t *testing.T, dir string) (*DatabaseRuntime, context.CancelFunc, error) {
	t.Helper()
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	runtime, err := InitializeSqliteDatabaseRuntimeWithLockProvider(ctx, config.SqliteConfig{Dir: dir}, config.AdminConfig{Boundary: "admin"}, provisioningTestLock{}, logger)
	return runtime, cancel, err
}

func TestDirectoryHasOneOwner(t *testing.T) {
	dir := t.TempDir()
	runtime, stop, err := startLockTestRuntime(t, dir)
	require.NoError(t, err)

	alias := filepath.Join(t.TempDir(), "alias")
	require.NoError(t, os.Symlink(dir, alias))
	for _, path := range []string{dir, alias} {
		_, _, err = startLockTestRuntime(t, path)
		require.ErrorIs(t, err, ErrDirectoryInUse)
	}
	_, _, err = startLockTestRuntime(t, t.TempDir())
	require.NoError(t, err, "other directories are independent")

	// Closed promises that the directory can be opened again at once.
	for range 20 {
		stop()
		<-runtime.Closed
		runtime, stop, err = startLockTestRuntime(t, dir)
		require.NoError(t, err)
	}
	stop()
	<-runtime.Closed
}

func TestFailedStartReleasesDirectory(t *testing.T) {
	dir := t.TempDir()
	blocked := filepath.Join(dir, "admin.db")
	require.NoError(t, os.Mkdir(blocked, 0o755))
	_, _, err := startLockTestRuntime(t, dir)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrDirectoryInUse)
	require.NoError(t, os.Remove(blocked))
	runtime, stop, err := startLockTestRuntime(t, dir)
	require.NoError(t, err)
	stop()
	<-runtime.Closed
}

// The lock must hold between processes and disappear with a killed one.
func TestDirectoryLockAcrossProcesses(t *testing.T) {
	if dir := os.Getenv(lockHelperDir); dir != "" {
		_, _, err := startLockTestRuntime(t, dir)
		require.NoError(t, err)
		_, _ = os.Stdout.WriteString("L")
		select {}
	}
	dir := t.TempDir()
	child := exec.Command(os.Args[0], "-test.run=^TestDirectoryLockAcrossProcesses$")
	child.Env = append(os.Environ(), lockHelperDir+"="+dir)
	output, err := child.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, child.Start())
	defer func() { _ = child.Process.Kill() }()
	ready := make([]byte, 1)
	_, err = output.Read(ready)
	require.NoError(t, err)
	require.Equal(t, "L", string(ready))

	_, _, err = startLockTestRuntime(t, dir)
	require.ErrorIs(t, err, ErrDirectoryInUse)
	require.NoError(t, child.Process.Kill())
	_ = child.Wait()
	runtime, stop, err := startLockTestRuntime(t, dir)
	require.NoError(t, err)
	stop()
	<-runtime.Closed
}
