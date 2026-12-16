package sqlite

import (
	"context"
	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	"path/filepath"
	"sync"
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

type provisioningTestLock struct{}

func (provisioningTestLock) AcquireLock(ctx context.Context, _ string) (orisun.LockLease, error) {
	return testContextLease{ctx: ctx}, nil
}

func TestSqliteBoundaryProvisionerMakesBoundaryAvailableToRuntime(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dir := t.TempDir()
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	runtime, err := InitializeSqliteDatabaseRuntimeWithLockProvider(
		ctx,
		config.SqliteConfig{Dir: dir, Synchronous: "FULL"},
		config.AdminConfig{Boundary: "admin"},
		provisioningTestLock{},
		logger,
	)
	require.NoError(t, err)

	definition := boundarymodel.Definition{
		Name:      "sales",
		Placement: boundarymodel.Placement{Backend: "sqlite", Namespace: "sales"},
	}
	require.NoError(t, runtime.ProvisionBoundary(ctx, definition))
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- runtime.InstallBoundary(ctx, definition)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	prepared, err := orisun.PrepareEventsForSave([]orisun.EventWithMapTags{{
		EventType: "SaleOpened", Data: map[string]any{"sale_id": "1"},
	}})
	require.NoError(t, err)
	_, _, err = runtime.SaveEvents.SavePrepared(ctx, prepared, "sales", nil)
	require.NoError(t, err)
	events, err := runtime.GetEvents.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: "sales"})
	require.NoError(t, err)
	require.Len(t, events, 1)

	require.FileExists(t, filepath.Join(dir, "sales.db"))
	require.FileExists(t, filepath.Join(dir, "sales_metadata.db"))
	saver := runtime.SaveEvents.(*SqliteSaveEvents)
	eventPools, _ := saver.registry.snapshots()
	require.Len(t, eventPools, 2)
}

func TestSqliteBoundaryProvisionerRejectsNamespaceMismatch(t *testing.T) {
	registry := NewBoundaryRegistry(nil, nil)
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	saver, err := newSqliteSaveEventsWithRegistry(registry, logger, config.SqliteGroupCommitConfig{})
	require.NoError(t, err)
	t.Cleanup(saver.close)
	provisioner := NewSqliteBoundaryProvisioner(
		config.SqliteConfig{Dir: t.TempDir()},
		config.AdminConfig{Boundary: "admin"},
		registry,
		saver,
	)
	err = provisioner.ProvisionBoundary(t.Context(), boundarymodel.Definition{
		Name: "sales", Placement: boundarymodel.Placement{Backend: "sqlite", Namespace: "other"},
	})
	require.Error(t, err)
}

type testContextLease struct{ ctx context.Context }

func (l testContextLease) Context() context.Context { return l.ctx }
func (l testContextLease) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.ctx.Err()
}
func (l testContextLease) Release() {}
