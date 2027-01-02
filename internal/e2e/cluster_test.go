package e2e

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	embeddedpg "github.com/OrisunLabs/Orisun/embedded/postgres"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// Each node relays its own commits, so a subscription on one node must hear
// about saves made through every node well inside the idle threshold.
func TestCommitsOnAnyClusterNodeWakeRemoteSubscriptions(t *testing.T) {
	nodes := startCluster(t, 3)
	d := deployment{backend: "postgres", namespace: func(string) string { return "public" }}
	d.createBoundary(t, nodes[0], "orders")
	for _, node := range nodes {
		requireActive(t, node, "orders")
	}

	received := subscribe(t, nodes[0], "orders", "Placed")
	time.Sleep(2 * time.Second) // Finish the empty catch-up read first.
	for i, node := range nodes {
		saved, err := node.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{event("Placed", map[string]any{"node": i})}, "orders", nil)
		require.NoError(t, err)
		requireDelivery(t, received, *saved)
	}
	for _, node := range nodes {
		require.Len(t, read(t, node, "orders", nil), len(nodes))
	}
}

func startCluster(t *testing.T, size int) []embeddedStore {
	t.Helper()
	server := startPostgres(t)
	ports := freePorts(t, size)
	stores := make([]embeddedStore, size)
	// Nodes need a JetStream quorum to start, so they must start together.
	var starting errgroup.Group
	for i := range size {
		cfg := postgresConfig(t, server)
		var routes []string
		for j, port := range ports {
			if j != i {
				routes = append(routes, fmt.Sprintf("nats://127.0.0.1:%d", port))
			}
		}
		cfg.Nats.ServerName = fmt.Sprintf("orisun-nats-%d", i)
		cfg.Nats.Cluster.Enabled = true
		cfg.Nats.Cluster.Password = "cluster-secret"
		cfg.Nats.Cluster.Host = "127.0.0.1"
		cfg.Nats.Cluster.Port = ports[i]
		cfg.Nats.Cluster.Routes = strings.Join(routes, ",")
		cfg.Nats.Cluster.Timeout = time.Minute
		logger := testLogger(t)
		starting.Go(func() error {
			ctx, cancel := context.WithCancel(context.Background())
			startup := time.AfterFunc(2*time.Minute, cancel)
			store, err := embeddedpg.Start(ctx, cfg, logger)
			if err != nil {
				cancel()
				return fmt.Errorf("start node %d: %w", i, err)
			}
			startup.Stop()
			stores[i] = store
			t.Cleanup(func() {
				store.Close(context.Background())
				cancel()
			})
			return nil
		})
	}
	require.NoError(t, starting.Wait())
	return stores
}

func freePorts(t *testing.T, count int) []int {
	t.Helper()
	ports := make([]int, count)
	for i := range ports {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		defer listener.Close()
		ports[i] = listener.Addr().(*net.TCPAddr).Port
	}
	return ports
}
