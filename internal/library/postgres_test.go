package library

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/internal/postgrestest"
	"github.com/goccy/go-json"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/require"
)

func openWith(t *testing.T, l *Library, options string) uint64 {
	t.Helper()
	opened := send(t, l, 0, "open", options)
	require.Nil(t, opened.Error)
	var result struct{ Store uint64 }
	require.NoError(t, json.Unmarshal(opened.Result, &result))
	t.Cleanup(func() { send(t, l, result.Store, "close", `{}`) })
	return result.Store
}

// Two stores stand for two processes: each is alone with its connections, and they
// meet only in PostgreSQL and NATS.
func TestPostgresStoresThatShareNATSWorkTogether(t *testing.T) {
	server, err := postgrestest.Start(t.Context(), postgrestest.Config{
		Image: "postgres:15-alpine", User: "postgres", Password: "postgres", Database: "orisun",
		Cmd: []string{"postgres", "-c", "fsync=off"},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Terminate(t.Context()) })
	nats, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoSigs: true})
	require.NoError(t, err)
	go nats.Start()
	t.Cleanup(nats.Shutdown)
	require.True(t, nats.ReadyForConnections(10*time.Second))

	options := fmt.Sprintf(`{"log_level":"error","nats_url":%q,"postgres":{"host":%q,"port":%s,"user":"postgres","password":"postgres","database":"orisun"}}`,
		nats.ClientURL(), server.Host, server.Port)
	l := New()
	first, second := openWith(t, l, options), openWith(t, l, options)
	for _, id := range []uint64{first, second} {
		require.Nil(t, send(t, l, id, "ensure_boundary", `{"name":"orders","schema":"sales"}`).Error)
	}
	require.Equal(t, "ALREADY_EXISTS", send(t, l, first, "ensure_boundary", `{"name":"orders","schema":"other"}`).Error.Code)

	subscribe := `{"boundary":"orders","subscriber_name":"projector","after_position":{}}`
	require.Nil(t, send(t, l, second, "subscribe", subscribe).Error)
	time.Sleep(time.Second) // Let it finish the empty catch-up read and wait for a wake-up.
	require.Nil(t, send(t, l, first, "subscribe", subscribe).Error)
	require.Equal(t, "ALREADY_EXISTS", send(t, l, first, "next", `{"subscription":1}`).Error.Code)

	require.Nil(t, send(t, l, first, "append", `{"boundary":"orders","events":[{"event_type":"Placed","data":"{}"}]}`).Error)
	started := time.Now()
	require.Contains(t, string(send(t, l, second, "next", `{"subscription":1}`).Result), "Placed")
	require.Less(t, time.Since(started), 5*time.Second, "the idle watchdog delivered the event, not the other store's hint")
}

// A server that accepts connections and never answers.
func TestClosingAnOwnerAbandonsAnUnreachableDatabase(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	l := New()
	opening := make(chan reply, 1)
	go func() {
		opening <- send(t, l, 0, "open", fmt.Sprintf(`{"dir":%q,"owner":1,"log_level":"error","postgres":{"host":"127.0.0.1","port":%d}}`,
			t.TempDir(), listener.Addr().(*net.TCPAddr).Port))
	}()
	connection, err := listener.Accept()
	require.NoError(t, err)
	defer connection.Close()

	started := time.Now()
	require.Nil(t, send(t, l, 0, "close_owner", `{"owner":1}`).Error)
	require.Less(t, time.Since(started), 5*time.Second)
	require.NotNil(t, (<-opening).Error)
}
