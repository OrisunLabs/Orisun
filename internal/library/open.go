package library

import (
	"context"
	"path/filepath"
	"strconv"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/embedded/postgres"
	"github.com/OrisunLabs/Orisun/embedded/sqlite"
	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
)

const (
	backendSQLite   = "sqlite"
	backendPostgres = "postgres"
)

// embeddedStore is what both embedding packages offer.
type embeddedStore interface {
	orisun.BoundaryIndexManager
	CreateBoundary(context.Context, boundarymodel.Definition) (boundarymodel.Boundary, error)
	GetBoundary(context.Context, string) (boundarymodel.Boundary, error)
	RequireBoundaryActive(string) error
	SaveEventsV2(context.Context, []orisun.EventWithMapTags, string, []*orisun.ConsistencyObservation) (*orisun.Position, error)
	GetEvents(context.Context, *orisun.GetEventsRequest) (orisun.ReadEventBatch, error)
	GetLatestByCriteria(context.Context, orisun.LatestByCriteriaQuery) (orisun.LatestByCriteriaBatch, error)
	SubscribeToEvents(context.Context, eventstore.SubscribeRequest, eventstore.EventHandler) error
}

type openOptions struct {
	// Dir holds the SQLite files and the embedded NATS state.
	Dir string `json:"dir"`
	// Postgres selects PostgreSQL in place of SQLite.
	Postgres *postgresOptions `json:"postgres"`
	// NATSURL names a NATS server to use in place of an embedded one.
	NATSURL  string `json:"nats_url"`
	LogLevel string `json:"log_level"`
	// Owner is the part of the host whose end closes the store. Zero means none.
	Owner uint64 `json:"owner"`
}

// postgresOptions leaves what is empty to the environment and the defaults.
type postgresOptions struct {
	Host        string `json:"host"`
	Port        uint16 `json:"port"`
	Database    string `json:"database"`
	User        string `json:"user"`
	Password    string `json:"password"`
	AdminSchema string `json:"admin_schema"`
	SSLMode     string `json:"ssl_mode"`
}

func (o *postgresOptions) apply(cfg *config.PostgresDBConfig) {
	port := ""
	if o.Port != 0 {
		port = strconv.Itoa(int(o.Port))
	}
	for _, setting := range []struct {
		target *string
		value  string
	}{
		{&cfg.Host, o.Host}, {&cfg.Port, port}, {&cfg.Name, o.Database}, {&cfg.User, o.User},
		{&cfg.Password, o.Password}, {&cfg.AdminSchema, o.AdminSchema}, {&cfg.SSLMode, o.SSLMode},
	} {
		if setting.value != "" {
			*setting.target = setting.value
		}
	}
}

// openStore gives up when ctx ends, but the store it returns outlives ctx.
func openStore(ctx context.Context, options openOptions) (*store, error) {
	cfg, err := config.LoadConfig()
	if err != nil {
		return nil, err
	}
	if options.NATSURL != "" {
		cfg.Nats.URL = options.NATSURL
	}
	if options.Dir == "" && (options.Postgres == nil || cfg.Nats.URL == "") {
		return nil, statuscode.New(statuscode.InvalidArgument, "dir is required for SQLite files and embedded NATS")
	}
	cfg.Sqlite.Dir = filepath.Join(options.Dir, "events")
	cfg.Nats.StoreDir = filepath.Join(options.Dir, "nats")
	level := options.LogLevel
	if level == "" {
		level = "warn"
	}
	logger, err := logging.ZapLogger(level)
	if err != nil {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "log_level: %v", err)
	}

	running, stop := context.WithCancel(context.Background())
	detach := context.AfterFunc(ctx, stop)
	var opened *store
	if options.Postgres != nil {
		options.Postgres.apply(&cfg.Postgres)
		var embedded *postgres.Store
		if embedded, err = postgres.Start(running, cfg, logger); err == nil {
			opened = newStore(embedded, backendPostgres, func() { embedded.Close(context.Background()); stop() })
		}
	} else {
		var embedded *sqlite.Store
		if embedded, err = sqlite.Start(running, cfg, logger); err == nil {
			opened = newStore(embedded, backendSQLite, func() { embedded.Close(); stop() })
		}
	}
	stillWanted := detach()
	if err != nil {
		stop()
		return nil, err
	}
	if !stillWanted {
		opened.close()
		return nil, statuscode.FromContextError(ctx.Err())
	}
	return opened, nil
}
