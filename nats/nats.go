package nats

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	c "github.com/OrisunLabs/Orisun/config"
	l "github.com/OrisunLabs/Orisun/logging"
	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type Runtime struct {
	JetStream jetstream.JetStream
	Conn      *natsgo.Conn
	Server    *server.Server

	ownsConn bool
}

// HealthCheck verifies that the JetStream control plane can answer a request.
// Connection status alone is insufficient because a NATS connection may be
// established while JetStream is unavailable.
func (r *Runtime) HealthCheck(ctx context.Context) error {
	if r == nil || r.JetStream == nil {
		return fmt.Errorf("JetStream runtime is not configured")
	}
	if r.Conn != nil && r.Conn.IsClosed() {
		return fmt.Errorf("NATS connection is closed")
	}
	if _, err := r.JetStream.AccountInfo(ctx); err != nil {
		return fmt.Errorf("query JetStream account info: %w", err)
	}
	return nil
}

func (r *Runtime) Close() {
	if r == nil {
		return
	}
	if r.Conn != nil && r.ownsConn {
		r.Conn.Close()
	}
	if r.Server != nil {
		r.Server.Shutdown()
	}
}

type Option func(*options)

type options struct {
	url         string
	conn        *natsgo.Conn
	jetStream   jetstream.JetStream
	connectOpts []natsgo.Option
	jsOpts      []jetstream.JetStreamOpt
}

func WithURL(url string, opts ...natsgo.Option) Option {
	return func(o *options) {
		o.url = url
		o.connectOpts = append(o.connectOpts, opts...)
	}
}

func WithConnection(conn *natsgo.Conn, opts ...jetstream.JetStreamOpt) Option {
	return func(o *options) {
		o.conn = conn
		o.jsOpts = append(o.jsOpts, opts...)
	}
}

func WithJetStream(js jetstream.JetStream) Option {
	return func(o *options) {
		o.jetStream = js
	}
}

func WithConnectOptions(opts ...natsgo.Option) Option {
	return func(o *options) {
		o.connectOpts = append(o.connectOpts, opts...)
	}
}

func WithJetStreamOptions(opts ...jetstream.JetStreamOpt) Option {
	return func(o *options) {
		o.jsOpts = append(o.jsOpts, opts...)
	}
}

func Start(ctx context.Context, config c.NatsConfig, logger l.Logger, runtimeOpts ...Option) (*Runtime, error) {
	opts := options{url: config.URL}
	for _, apply := range runtimeOpts {
		apply(&opts)
	}

	if config.PublishAsyncMaxPending > 0 {
		opts.jsOpts = append(opts.jsOpts, jetstream.WithPublishAsyncMaxPending(config.PublishAsyncMaxPending))
	}

	if opts.jetStream != nil {
		return &Runtime{JetStream: opts.jetStream}, nil
	}

	if opts.conn != nil {
		js, err := jetstream.New(opts.conn, opts.jsOpts...)
		if err != nil {
			return nil, err
		}
		if err := waitForJetStream(ctx, js, logger); err != nil {
			return nil, err
		}
		return &Runtime{JetStream: js, Conn: opts.conn}, nil
	}

	if strings.TrimSpace(opts.url) != "" {
		nc, err := natsgo.Connect(opts.url, opts.connectOpts...)
		if err != nil {
			return nil, err
		}
		js, err := jetstream.New(nc, opts.jsOpts...)
		if err != nil {
			nc.Close()
			return nil, err
		}
		if err := waitForJetStream(ctx, js, logger); err != nil {
			nc.Close()
			return nil, err
		}
		logger.Info("Connected to external NATS at ", nc.ConnectedUrlRedacted())
		return &Runtime{JetStream: js, Conn: nc, ownsConn: true}, nil
	}

	natsOptions, err := createNATSOptions(config, logger)
	if err != nil {
		return nil, err
	}
	natsServer, err := startNATSServer(natsOptions, natsStartupTimeout(config.Cluster.Timeout), logger)
	if err != nil {
		return nil, err
	}

	nc, err := natsgo.Connect("", natsgo.InProcessServer(natsServer), natsgo.Token(natsOptions.Authorization))
	if err != nil {
		natsServer.Shutdown()
		return nil, err
	}

	js, err := jetstream.New(nc, opts.jsOpts...)
	if err != nil {
		nc.Close()
		natsServer.Shutdown()
		return nil, err
	}
	if err := waitForJetStream(ctx, js, logger); err != nil {
		nc.Close()
		natsServer.Shutdown()
		return nil, err
	}
	return &Runtime{JetStream: js, Conn: nc, Server: natsServer, ownsConn: true}, nil
}

func createNATSOptions(config c.NatsConfig, logger l.Logger) (server.Options, error) {
	options := server.Options{
		ServerName: config.ServerName,
		// The store connects in process, so nothing needs a client port.
		DontListen: !config.Cluster.Enabled,
		// By default the server handles SIGINT and SIGTERM itself and exits the
		// process before the application can close the store.
		NoSigs:     true,
		MaxPayload: config.MaxPayload,
		JetStream:  true,
		StoreDir:   config.StoreDir,
	}

	if config.Cluster.Enabled {
		if config.Cluster.Username == "" || config.Cluster.Password == "" {
			return server.Options{}, errors.New(
				"embedded NATS clustering requires ORISUN_NATS_CLUSTER_USERNAME and ORISUN_NATS_CLUSTER_PASSWORD")
		}
		// Routing waits for a client port to open, so a clustered server cannot
		// do without one. Only this process learns how to use it.
		options.Host = "127.0.0.1"
		options.Port = server.RANDOM_PORT
		options.Authorization = rand.Text()
		options.Cluster = server.ClusterOpts{
			Name:     config.Cluster.Name,
			Host:     config.Cluster.Host,
			Port:     config.Cluster.Port,
			Username: config.Cluster.Username,
			Password: config.Cluster.Password,
		}
		routes, err := parseRoutes(config.Cluster)
		if err != nil {
			return server.Options{}, err
		}
		options.Routes = routes
		logger.Info("Nats cluster is enabled, running in clustered mode")
		logger.Infof(
			"Cluster configuration: Name=%v, Host=%v, Port=%v, Routes=%d",
			config.Cluster.Name,
			config.Cluster.Host,
			config.Cluster.Port,
			len(routes),
		)
	} else {
		logger.Info("Nats cluster is disabled, running in standalone mode")
	}

	return options, nil
}

func startNATSServer(options server.Options, timeout time.Duration, logger l.Logger) (*server.Server, error) {
	natsServer, err := server.NewServer(&options)
	if err != nil {
		return nil, err
	}

	serverLog := &serverLogger{Logger: logger, fatal: make(chan string, 1)}
	natsServer.SetLogger(serverLog, false, false)
	go natsServer.Start()
	ready := make(chan bool, 1)
	go func() { ready <- natsServer.ReadyForConnections(timeout) }()
	select {
	case ok := <-ready:
		if !ok {
			natsServer.Shutdown()
			return nil, fmt.Errorf("NATS server was not ready within %s", timeout)
		}
	case message := <-serverLog.fatal:
		natsServer.Shutdown()
		return nil, fmt.Errorf("NATS server failed to start: %s", message)
	}
	logger.Info("Embedded NATS server started")

	return natsServer, nil
}

// serverLogger sends the NATS server's log to the application's logger. The
// server reports a failure such as an occupied port only by logging it as fatal,
// which must not end the process.
type serverLogger struct {
	l.Logger
	fatal chan string
}

func (s *serverLogger) Noticef(format string, args ...any) { s.Infof(format, args...) }
func (s *serverLogger) Tracef(format string, args ...any)  { s.Debugf(format, args...) }
func (s *serverLogger) Fatalf(format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	s.Errorf("NATS server: %s", message)
	select {
	case s.fatal <- message:
	default:
	}
}

func natsStartupTimeout(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return 30 * time.Second
	}
	return timeout
}

func waitForJetStream(ctx context.Context, js jetstream.JetStream, logger l.Logger) error {
	jetStreamTestDone := make(chan error, 1)

	go func() {
		for {
			if err := ctx.Err(); err != nil {
				jetStreamTestDone <- err
				return
			}

			streamName := "test_jetstream"
			_, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
				Name: streamName,
				Subjects: []string{
					streamName + ".test",
				},
				MaxMsgs: 1,
				Storage: jetstream.MemoryStorage,
			})

			if err != nil {
				logger.Warnf("failed to add stream: %v %v", streamName, err)
				select {
				case <-ctx.Done():
					jetStreamTestDone <- ctx.Err()
					return
				case <-time.After(5 * time.Second):
					continue
				}
			}

			r, err := js.Publish(ctx, streamName+".test", []byte("test"))
			if err != nil {
				logger.Warnf("Failed to publish to JetStream, retrying in 5 second: %v", err)
				select {
				case <-ctx.Done():
					jetStreamTestDone <- ctx.Err()
					return
				case <-time.After(5 * time.Second):
				}
			} else {
				logger.Infof("Published to JetStream: %v", r)
				jetStreamTestDone <- nil
				break
			}
		}
	}()

	select {
	case err := <-jetStreamTestDone:
		if err != nil {
			return err
		}
		logger.Info("JetStream system is available")
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// parseRoutes gives each route the cluster's credentials unless it has its own.
func parseRoutes(cluster c.NatsClusterConfig) ([]*url.URL, error) {
	routes := cluster.GetRoutes()
	urls := make([]*url.URL, 0, len(routes))
	for i, route := range routes {
		u, err := url.Parse(route)
		if err != nil {
			// The parse error quotes the route, which may carry credentials.
			return nil, fmt.Errorf("NATS cluster route %d is not a valid URL", i+1)
		}
		if u.User == nil {
			u.User = url.UserPassword(cluster.Username, cluster.Password)
		}
		urls = append(urls, u)
	}
	return urls, nil
}
