// Package postgrestest starts disposable PostgreSQL servers for tests.
package postgrestest

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// loopback is both where Docker publishes the server and where tests connect.
// Letting Docker choose a port on every address can pick one that another process
// already holds on loopback alone; connections then reach that process rather
// than the container.
const loopback = "127.0.0.1"

type Config struct {
	Image    string
	User     string
	Password string
	Database string
	// Cmd replaces the image's default command, to set server options.
	Cmd []string
}

type Server struct {
	testcontainers.Container
	Host string
	Port string
}

// Start returns once the server accepts connections. The caller terminates it.
func Start(ctx context.Context, cfg Config) (*Server, error) {
	hostPort, err := freePort()
	if err != nil {
		return nil, fmt.Errorf("find a free port: %w", err)
	}
	started, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        cfg.Image,
			ExposedPorts: []string{"5432/tcp"},
			HostConfigModifier: func(host *container.HostConfig) {
				host.PortBindings = network.PortMap{
					network.MustParsePort("5432/tcp"): {{HostIP: netip.MustParseAddr(loopback), HostPort: hostPort}},
				}
			},
			Env: map[string]string{
				"POSTGRES_USER":     cfg.User,
				"POSTGRES_PASSWORD": cfg.Password,
				"POSTGRES_DB":       cfg.Database,
			},
			Cmd: cfg.Cmd,
			// The image initializes with a temporary server that logs readiness
			// first and does not listen on TCP; the second message is the real one.
			WaitingFor: wait.ForAll(
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithStartupTimeoutDefault(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		return nil, fmt.Errorf("start PostgreSQL container: %w", terminate(ctx, started, err))
	}
	return &Server{Container: started, Host: loopback, Port: hostPort}, nil
}

// freePort asks the operating system for an unused loopback port. Docker fails to
// start the container if another process takes it first, so a lost race is an
// error and never a connection to the wrong server.
func freePort() (string, error) {
	listener, err := net.Listen("tcp4", net.JoinHostPort(loopback, "0"))
	if err != nil {
		return "", err
	}
	defer listener.Close()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	return port, err
}

func terminate(ctx context.Context, started testcontainers.Container, cause error) error {
	if started == nil {
		return cause
	}
	if err := started.Terminate(ctx); err != nil {
		return fmt.Errorf("%w (and terminate container: %v)", cause, err)
	}
	return cause
}
