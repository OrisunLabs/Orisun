package nats

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	c "github.com/OrisunLabs/Orisun/config"
	natsserver "github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
)

type testLogger struct{}

func (testLogger) IsDebugEnabled() bool  { return false }
func (testLogger) Debug(...any)          {}
func (testLogger) Debugf(string, ...any) {}
func (testLogger) Info(...any)           {}
func (testLogger) Infof(string, ...any)  {}
func (testLogger) Warn(...any)           {}
func (testLogger) Warnf(string, ...any)  {}
func (testLogger) Error(...any)          {}
func (testLogger) Errorf(string, ...any) {}
func (testLogger) Fatal(...any)          {}
func (testLogger) Fatalf(string, ...any) {}

func testNatsConfig(t *testing.T) c.NatsConfig {
	t.Helper()
	return c.NatsConfig{
		ServerName: "orisun-test",
		MaxPayload: 1048576,
		StoreDir:   t.TempDir(),
		Cluster: c.NatsClusterConfig{
			Timeout: 5 * time.Second,
		},
	}
}

func TestStartUsesEmbeddedNATSByDefault(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	runtime, err := Start(ctx, testNatsConfig(t), testLogger{})
	if err != nil {
		t.Fatalf("Start() returned error: %v", err)
	}
	defer runtime.Close()

	if runtime.Server == nil {
		t.Fatal("expected embedded NATS server")
	}
	if runtime.Conn == nil {
		t.Fatal("expected NATS connection")
	}
	if runtime.JetStream == nil {
		t.Fatal("expected JetStream context")
	}
	if err := runtime.HealthCheck(ctx); err != nil {
		t.Fatalf("HealthCheck() returned error: %v", err)
	}
	runtime.Close()
	if err := runtime.HealthCheck(ctx); err == nil {
		t.Fatal("HealthCheck() succeeded after runtime close")
	}
}

func TestStartConnectsToExternalNATSURL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	external, err := startNATSServer(natsserver.Options{
		ServerName: "orisun-test-external",
		Port:       -1,
		JetStream:  true,
		StoreDir:   t.TempDir(),
	}, 5*time.Second, testLogger{})
	if err != nil {
		t.Fatalf("failed to start external NATS: %v", err)
	}
	defer external.Shutdown()

	cfg := testNatsConfig(t)
	cfg.URL = external.ClientURL()
	runtime, err := Start(ctx, cfg, testLogger{})
	if err != nil {
		t.Fatalf("Start() returned error: %v", err)
	}

	if runtime.Server != nil {
		t.Fatal("did not expect Orisun to start an embedded NATS server")
	}
	if runtime.Conn == nil {
		t.Fatal("expected NATS connection")
	}

	runtime.Close()
	if !external.Running() {
		t.Fatal("external NATS server should remain caller-owned")
	}
}

func TestStartReturnsErrorForInvalidExternalNATSURL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	cfg := testNatsConfig(t)
	cfg.URL = "nats://127.0.0.1:1"
	_, err := Start(ctx, cfg, testLogger{}, WithConnectOptions(natsgo.Timeout(10*time.Millisecond)))
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestEmbeddedNATSOpensNoClientPort(t *testing.T) {
	runtime, err := Start(t.Context(), testNatsConfig(t), testLogger{})
	if err != nil {
		t.Fatalf("Start() returned error: %v", err)
	}
	defer runtime.Close()

	if addr := runtime.Server.Addr(); addr != nil {
		t.Fatalf("embedded NATS listens on %s", addr)
	}
}

func TestEmbeddedClusterRequiresCredentials(t *testing.T) {
	cfg := testNatsConfig(t)
	cfg.Cluster.Enabled = true
	cfg.Cluster.Username = "nats"

	_, err := Start(t.Context(), cfg, testLogger{})
	if err == nil || !strings.Contains(err.Error(), "ORISUN_NATS_CLUSTER_PASSWORD") {
		t.Fatalf("Start() error = %v", err)
	}
}

func TestClusterAcceptsOnlyRoutesWithItsPassword(t *testing.T) {
	seed := startClusterNode(t, "seed", "secret", "")
	route := "nats://" + seed.ClusterAddr().String()

	// An unauthenticated server is what every release up to 0.18.0 ran.
	u, err := url.Parse(route)
	if err != nil {
		t.Fatal(err)
	}
	open, err := startNATSServer(natsserver.Options{
		ServerName: "open", Host: "127.0.0.1", Port: -1, NoSigs: true,
		Cluster: natsserver.ClusterOpts{Name: "test", Host: "127.0.0.1", Port: -1},
		Routes:  []*url.URL{u},
	}, 5*time.Second, testLogger{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(open.Shutdown)
	startClusterNode(t, "wrong", "other", route)
	time.Sleep(2 * time.Second) // Long enough for both to dial more than once.
	if routes := seed.NumRoutes(); routes != 0 {
		t.Fatalf("seed accepted %d routes without its password", routes)
	}

	startClusterNode(t, "member", "secret", route)
	deadline := time.Now().Add(10 * time.Second)
	for seed.NumRoutes() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("seed rejected a route with its password")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestStartReturnsAnErrorWhenTheClusterPortIsTaken(t *testing.T) {
	taken, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	cfg := testNatsConfig(t)
	cfg.Cluster = c.NatsClusterConfig{
		Enabled: true, Name: "test", Host: "127.0.0.1", Port: taken.Addr().(*net.TCPAddr).Port,
		Username: "nats", Password: "secret", Timeout: time.Minute,
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	_, err = Start(ctx, cfg, testLogger{})
	if err == nil || ctx.Err() != nil || !strings.Contains(err.Error(), "address already in use") {
		t.Fatalf("Start() error = %v", err)
	}
}

func TestClusterNodeClientPortIsPrivate(t *testing.T) {
	node := startClusterNode(t, "node", "secret", "")
	if addr := node.Addr().(*net.TCPAddr); !addr.IP.IsLoopback() {
		t.Fatalf("client port listens on %s", addr)
	}
	if _, err := natsgo.Connect(node.ClientURL()); !errors.Is(err, natsgo.ErrAuthorization) {
		t.Fatalf("Connect() error = %v", err)
	}
}

func startClusterNode(t *testing.T, name, password, routes string) *natsserver.Server {
	t.Helper()
	cfg := testNatsConfig(t)
	cfg.ServerName = name
	cfg.Cluster = c.NatsClusterConfig{
		Enabled: true, Name: "test", Host: "127.0.0.1", Port: -1,
		Username: "nats", Password: password, Routes: routes,
	}
	options, err := createNATSOptions(cfg, testLogger{})
	if err != nil {
		t.Fatal(err)
	}
	if routes == "" {
		options.Routes = nil
	}
	options.JetStream = false // Only routing is under test.
	node, err := startNATSServer(options, 5*time.Second, testLogger{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(node.Shutdown)
	return node
}
