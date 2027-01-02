package postgres

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/postgrestest"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/stretchr/testify/require"
)

func TestReactions(t *testing.T) {
	cfg := c.InitializeConfig()
	cfg.Backend.Type = "postgres"
	server, err := postgrestest.Start(t.Context(), postgrestest.Config{Image: "postgres:13", User: "test", Password: "test", Database: "testdb"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Terminate(context.Background()) })
	cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.SSLMode = server.Host, server.Port, "disable"
	cfg.Postgres.User, cfg.Postgres.Password, cfg.Postgres.Name = "test", "test", "testdb"
	cfg.Nats.Port = -1
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	logger, err := logging.ZapLogger("fatal") // servers that stop complain
	require.NoError(t, err)
	clock := &storagecontract.Clock{}
	clock.Set("2026-01-15T12:00:00Z")
	start := func() *Store {
		cfg.Nats.StoreDir = t.TempDir()
		store, err := Start(t.Context(), cfg, logger, WithClock(clock.Now))
		require.NoError(t, err)
		return store
	}
	active := func(store *Store, boundary string) {
		require.Eventually(t, func() bool { return store.RequireBoundaryActive(boundary) == nil }, 15*time.Second, 10*time.Millisecond)
	}
	store := start()
	for _, boundary := range []string{"contract", "fees", "bank", "ledger", "payments", "books", "samples", "other"} {
		_, err := store.CreateBoundary(t.Context(), boundarymodel.Definition{
			Name: boundary, Description: "Fees", Placement: boundarymodel.Placement{Backend: "postgres", Namespace: "fees"},
		})
		require.NoError(t, err)
		active(store, boundary)
	}
	t.Run("contract", func(t *testing.T) { storagecontract.Reactions(t, store.OrisunServer, store, "contract", clock) })

	t.Run("definitions", func(t *testing.T) { storagecontract.Definitions(t, store.OrisunServer, "samples", "other", clock) })

	t.Run("messages", func(t *testing.T) { storagecontract.Messages(t, store.OrisunServer, store, "bank", "ledger") })

	// The servers do not share a NATS, and so each believes that it holds the
	// lease. That must not charge anybody twice either.
	t.Run("two servers that stop at random", func(t *testing.T) {
		const accounts, months = 30, 24
		clock.Set("2026-01-15T12:00:00Z")
		storagecontract.OpenFeeAccounts(t, store.OrisunServer, "fees", accounts)
		clock.Set("2028-01-02T00:00:00Z")
		other := start()
		stops := 0
		for began := time.Now(); ; stops++ {
			require.Less(t, time.Since(began), time.Minute)
			time.Sleep(time.Duration(rand.IntN(700)) * time.Millisecond)
			charges, err := storagecontract.CountFees(t.Context(), store.OrisunServer, "fees")
			require.NoError(t, err)
			if charges >= accounts*months {
				break
			}
			other.Close(context.Background())
			store, other = start(), store
			active(store, "fees")
		}
		t.Logf("%d stops", stops)
		time.Sleep(time.Second) // for charges that must not happen
		storagecontract.RequireEveryFeeOnce(t, store.OrisunServer, "fees", accounts, months)
		other.Close(context.Background())
	})
	t.Run("messages while two servers stop at random", func(t *testing.T) {
		const postings = 600
		other := start()
		active(other, "payments")
		active(other, "books")
		storagecontract.OpenMessages(t, store.OrisunServer, "payments", "books", postings)
		stops := 0
		for began := time.Now(); ; stops++ {
			require.Less(t, time.Since(began), time.Minute)
			time.Sleep(time.Duration(rand.IntN(700)) * time.Millisecond)
			sent, err := storagecontract.CountMessages(t.Context(), store.OrisunServer, "payments", "books")
			require.NoError(t, err)
			if sent >= 2*postings {
				break
			}
			other.Close(context.Background())
			store, other = start(), store
			active(store, "payments")
			active(store, "books")
		}
		t.Logf("%d stops", stops)
		time.Sleep(time.Second) // for messages that must not be sent
		storagecontract.RequireEveryMessageOnce(t, store.OrisunServer, "payments", "books", postings)
		other.Close(context.Background())
	})
	store.Close(context.Background())
}
